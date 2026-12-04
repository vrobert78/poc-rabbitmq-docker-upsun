<?php

namespace App\Verification;

use App\RabbitMq\RabbitMqConnector;
use App\Stream\Amqp10\MessageCodec;
use App\Stream\HashRouting;
use App\Stream\OffsetSpec;
use App\Stream\StreamConnection;
use App\SuperStream\DemoMessage;
use App\SuperStream\DemoMessageFactory;
use App\SuperStream\SingleActiveConsumer;
use App\SuperStream\SuperStreamProducer;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;

/**
 * End-to-end checks that the broker is reachable from the app container and that
 * super streams work over every interface a PHP app would use.
 */
final class SuperStreamVerifier
{
    /**
     * Retention for demo streams: 100 MB per partition, in 10 MB segments.
     * Retention removes whole segments, so with the 500 MB default segment size a 100 MB limit would never apply.
     */
    private const STREAM_ARGUMENTS = ['max-length-bytes' => '100000000', 'stream-max-segment-size-bytes' => '10000000'];

    /** @var list<CheckResult> */
    private array $results = [];
    /** @var (\Closure(CheckResult): void)|null */
    private ?\Closure $listener = null;
    private bool $aborted = false;

    public function __construct(private readonly RabbitMqConnector $rabbitMq)
    {
    }

    /**
     * Connectivity only: ports, management API, stream protocol handshake.
     *
     * @param (\Closure(CheckResult): void)|null $listener called as each check completes
     *
     * @return list<CheckResult>
     */
    public function probe(?\Closure $listener = null): array
    {
        $this->start($listener);
        $this->runProbe();

        return $this->results;
    }

    /**
     * @param (\Closure(CheckResult): void)|null $listener called as each check completes
     *
     * @return list<CheckResult>
     */
    public function verify(VerifyOptions $options, ?\Closure $listener = null): array
    {
        $this->start($listener);
        $this->runProbe();
        $this->runSuperStream($options);

        return $this->results;
    }

    /** @param list<CheckResult> $results */
    public static function hasFailures(array $results): bool
    {
        return [] !== array_filter($results, static fn (CheckResult $r) => Status::Fail === $r->status);
    }

    private function runProbe(): void
    {
        $s = $this->rabbitMq->settings;

        $this->check('config', fn () => [Status::Info, \sprintf(
            'host %s (from %s), AMQP :%d, streams :%d, management %s, user %s',
            $s->host, $s->source, $s->amqpPort, $s->streamPort, $s->managementUrl, $s->user,
        )]);
        $this->check('config.password', fn () => '' !== $s->password
            ? 'password set'
            : throw new \RuntimeException('no password: set RMQ_PASSWORD, or run on Upsun where it is derived from PLATFORM_PROJECT_ENTROPY'), critical: true);

        // Not critical: when a port is closed, the management checks still tell whether the broker runs.
        $this->check('tcp.amqp', fn () => $this->tcp($s->host, $s->amqpPort));
        $this->check('tcp.stream', fn () => $this->tcp($s->host, $s->streamPort));

        $this->check('management.overview', function () {
            $overview = $this->rabbitMq->management('/overview');
            $listeners = array_map(static fn (array $l) => $l['protocol'].':'.$l['port'], $overview['listeners'] ?? []);
            $detail = \sprintf('RabbitMQ %s on Erlang %s, node %s, listeners %s', $overview['rabbitmq_version'], $overview['erlang_version'], $overview['node'], implode(' ', $listeners));

            return [\in_array('stream:'.$this->rabbitMq->settings->streamPort, $listeners, true) ? Status::Pass : Status::Fail, $detail];
        });

        $this->check('management.plugins', function () {
            $plugins = $this->rabbitMq->enabledPlugins();
            $missing = array_diff(['rabbitmq_stream', 'rabbitmq_stream_management'], $plugins);

            return [[] === $missing ? Status::Pass : Status::Fail, 'enabled: '.implode(', ', $plugins).([] === $missing ? '' : '; missing: '.implode(', ', $missing))];
        });

        $this->check('stream.handshake', function () {
            $connection = $this->rabbitMq->stream('verify-probe');
            $server = $connection->serverProperties();
            $open = $connection->connectionProperties();
            $connection->close();

            return \sprintf(
                'stream protocol: authenticated, server %s %s, frame max %d, heartbeat %ds, advertised %s:%s',
                $server['product'] ?? '?', $server['version'] ?? '?', $connection->frameMax(), $connection->heartbeat(),
                $open['advertised_host'] ?? '?', $open['advertised_port'] ?? '?',
            );
        }, critical: true);

        $this->check('stream.advertised-host', function () {
            $connection = $this->rabbitMq->stream('verify-advertised');
            $advertised = $connection->connectionProperties()['advertised_host'] ?? '';
            $connection->close();

            return $advertised === $this->rabbitMq->settings->host
                ? [Status::Pass, \sprintf('broker advertises %s, the host this app connects to: clients that look up partition leaders reach them', $advertised)]
                : [Status::Warn, \sprintf('broker advertises "%s" but the app connects to "%s": official clients follow the advertised host for leaders; set stream.advertised_host', $advertised, $this->rabbitMq->settings->host)];
        });
    }

    private function runSuperStream(VerifyOptions $o): void
    {
        $name = $o->superStream;
        $partitions = array_map(static fn (int $i) => $name.'-'.$i, range(0, $o->partitions - 1));
        $factory = new DemoMessageFactory($name, $o->keys);
        /** @var array<string, int> $expected message id => partition index */
        $expected = [];
        /** @var array<int, int> $lastOffsets partition index => last offset seen */
        $lastOffsets = [];
        $admin = $producer = null;
        $members = [];

        try {
            $this->check('superstream.create', function () use (&$admin, $name, $partitions) {
                $admin = $this->rabbitMq->stream('verify-admin');
                $admin->deleteSuperStream($name); // leftover of an interrupted run
                $admin->createSuperStream($name, $partitions, array_map('strval', array_keys($partitions)), self::STREAM_ARGUMENTS);

                return \sprintf('CreateSuperStream "%s": %d partitions, binding keys 0..%d', $name, \count($partitions), \count($partitions) - 1);
            }, critical: true);

            $this->check('superstream.partitions', function () use (&$admin, $name, $partitions) {
                $listed = $admin->partitions($name);
                $routed = $admin->route('1', $name);
                if ($listed !== $partitions || $routed !== [$partitions[1]]) {
                    throw new \RuntimeException(\sprintf('Partitions returned [%s], Route("1") returned [%s]', implode(', ', $listed), implode(', ', $routed)));
                }

                return \sprintf('Partitions → [%s]; Route("1") → [%s]', implode(', ', $listed), implode(', ', $routed));
            }, critical: true);

            $this->check('superstream.topology', fn () => $this->checkTopology($name, $partitions));

            $this->check('superstream.metadata', function () use (&$admin, $partitions) {
                $leaders = [];
                foreach ($admin->metadata($partitions) as $stream => $meta) {
                    if (1 !== $meta['code'] || null === $meta['leader']) {
                        throw new \RuntimeException(\sprintf('%s: no leader (response code %d)', $stream, $meta['code']));
                    }
                    $leaders[] = \sprintf('%s@%s:%d', $stream, $meta['leader']['host'], $meta['leader']['port']);
                }

                return 'leaders '.implode(', ', $leaders);
            });

            $this->check('publish.stream', function () use (&$producer, &$expected, $factory, $partitions, $o) {
                $producer = new SuperStreamProducer($this->rabbitMq->stream('verify-producer'), $partitions);
                $messages = $factory->next($o->streamMessages, 'stream');
                $start = microtime(true);
                $result = $producer->send($messages, $o->timeout);
                $seconds = microtime(true) - $start;
                foreach ($messages as $message) {
                    $expected[$message->id()] = HashRouting::partitionIndex($message->key, \count($partitions));
                }

                return [
                    $result['confirmed'] === \count($messages) && 0 === $result['errors'] ? Status::Pass : Status::Fail,
                    \sprintf('%d/%d confirmed, %d errors, %.0f msg/s; hash routing split %s',
                        $result['confirmed'], \count($messages), $result['errors'], \count($messages) / max($seconds, 0.001), $this->split($result['per_partition'])),
                ];
            }, critical: true);

            // Closures that add to $expected / $lastOffsets capture them by reference (arrow functions copy).
            $this->check('publish.amqp091', function () use ($name, $partitions, $factory, $o, &$expected) {
                return $this->publishAmqp($name, $partitions, $factory->next($o->amqpMessages, 'amqp091'), $expected, $o->timeout);
            }, critical: true);

            $this->check('consume.stream', function () use ($partitions, $expected, $o, &$lastOffsets) {
                return $this->consumeStream($partitions, $expected, $lastOffsets, $o->timeout);
            });
            $this->check('consume.amqp091', fn () => $this->consumeAmqp($partitions, $expected, $o->timeout));
            $this->check('offset.tracking', fn () => $this->offsetTracking($partitions[0], $lastOffsets[0] ?? 0));

            $this->runSingleActiveConsumer($o, $name, $partitions, $factory, $producer, $expected, $members);

            $this->check('stream.stats', function () use (&$admin, $partitions) {
                $stats = [];
                foreach ($partitions as $partition) {
                    $s = $admin->streamStats($partition);
                    $stats[] = \sprintf('%s committed_chunk_id=%d', $partition, $s['committed_chunk_id'] ?? -1);
                }

                return [Status::Info, implode(', ', $stats)];
            });
        } finally {
            foreach ($members as $member) {
                $member->leave();
            }
            try {
                $producer?->close();
            } catch (\Throwable) {
                // best effort
            }
            $this->check('superstream.cleanup', function () use (&$admin, $name, $o) {
                if ($o->keep) {
                    return [Status::Info, \sprintf('kept "%s" (--keep)', $name)];
                }
                $admin ??= $this->rabbitMq->stream('verify-admin');
                $deleted = $admin->deleteSuperStream($name);
                $admin->close();

                return [Status::Info, $deleted ? \sprintf('deleted "%s" and its partitions', $name) : 'nothing to delete'];
            }, force: true);
        }
    }

    /** @param list<string> $partitions */
    private function checkTopology(string $name, array $partitions): array
    {
        $exchange = array_values(array_filter($this->rabbitMq->management('/exchanges'), static fn (array $e) => $e['name'] === $name))[0] ?? null;
        $queues = array_filter($this->rabbitMq->management('/queues'), static fn (array $q) => \in_array($q['name'], $partitions, true));
        $bindings = array_filter($this->rabbitMq->management('/bindings'), static fn (array $b) => $b['source'] === $name);

        $problems = [];
        if (null === $exchange || 'direct' !== $exchange['type'] || true !== ($exchange['arguments']['x-super-stream'] ?? null)) {
            $problems[] = 'exchange missing or without x-super-stream=true';
        }
        $streamQueues = array_filter($queues, static fn (array $q) => 'stream' === $q['type']);
        if (\count($streamQueues) !== \count($partitions)) {
            $problems[] = \sprintf('%d/%d partitions are stream queues', \count($streamQueues), \count($partitions));
        }
        $bound = [];
        foreach ($bindings as $binding) {
            $bound[] = \sprintf('%s→%s(order %s)', $binding['routing_key'], $binding['destination'], $binding['arguments']['x-stream-partition-order'] ?? '?');
        }
        if (\count($bindings) !== \count($partitions)) {
            $problems[] = \sprintf('%d bindings for %d partitions', \count($bindings), \count($partitions));
        }

        return [
            [] === $problems ? Status::Pass : Status::Fail,
            \sprintf('management API: direct exchange "%s" (x-super-stream), %d stream queues, bindings %s%s',
                $name, \count($streamQueues), implode(' ', $bound), [] === $problems ? '' : ' — '.implode('; ', $problems)),
        ];
    }

    /**
     * Publishes through the super stream exchange over AMQP 0.9.1, routing with the same hash as the stream clients.
     *
     * @param list<string>       $partitions
     * @param list<DemoMessage>  $messages
     * @param array<string, int> $expected
     */
    private function publishAmqp(string $name, array $partitions, array $messages, array &$expected, float $timeout): array
    {
        $connection = $this->rabbitMq->amqp();
        try {
            $channel = $connection->channel();
            $channel->exchange_declare($name, 'direct', passive: true);
            $channel->confirm_select();
            $acked = $nacked = $returned = 0;
            $channel->set_ack_handler(static function () use (&$acked) { ++$acked; });
            $channel->set_nack_handler(static function () use (&$nacked) { ++$nacked; });
            $channel->set_return_listener(static function () use (&$returned) { ++$returned; });

            $perPartition = array_fill(0, \count($partitions), 0);
            foreach ($messages as $message) {
                $index = HashRouting::partitionIndex($message->key, \count($partitions));
                ++$perPartition[$index];
                $expected[$message->id()] = $index;
                $channel->basic_publish(new AMQPMessage($message->body(), [
                    'content_type' => 'application/json',
                    'delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT,
                    'message_id' => $message->id(),
                    'application_headers' => new AMQPTable(['key' => $message->key, 'seq' => $message->seq, 'via' => $message->via]),
                ]), $name, (string) $index, mandatory: true);
            }
            $channel->wait_for_pending_acks_returns($timeout);
            $channel->close();
        } finally {
            $connection->close();
        }

        return [
            $acked === \count($messages) && 0 === $nacked + $returned ? Status::Pass : Status::Fail,
            \sprintf('basic.publish to exchange "%s" with routing key = partition: %d/%d acked, %d nacked, %d unroutable; split %s',
                $name, $acked, \count($messages), $nacked, $returned, $this->split($perPartition)),
        ];
    }

    /**
     * Reads every partition from the start over the stream protocol and checks routing, per-key order, loss and duplicates.
     *
     * @param list<string>       $partitions
     * @param array<string, int> $expected
     * @param array<int, int>    $lastOffsets
     */
    private function consumeStream(array $partitions, array $expected, array &$lastOffsets, float $timeout): array
    {
        /** @var array<int, list<array{offset: int, message: DemoMessage, headers: array<string, mixed>}>> $received */
        $received = array_fill(0, \count($partitions), []);
        $total = 0;
        $connection = $this->rabbitMq->stream('verify-consumer');
        foreach ($partitions as $index => $partition) {
            $connection->subscribe($index, $partition, OffsetSpec::first(), static function (int $offset, string $raw) use ($index, &$received, &$total) {
                $decoded = MessageCodec::decode($raw);
                $received[$index][] = ['offset' => $offset, 'message' => DemoMessage::fromBody($decoded['body']), 'headers' => $decoded['application_properties']];
                ++$total;
            });
        }
        $deadline = microtime(true) + $timeout;
        while ($total < \count($expected) && microtime(true) < $deadline) {
            $connection->pollOnce(0.2);
        }
        $connection->poll(0.5); // anything beyond the expected count would be a duplicate
        $connection->close();

        $problems = [];
        $seen = [];
        $fromAmqp = $headersOk = 0;
        foreach ($received as $index => $entries) {
            $previousOffset = -1;
            $lastSeq = [];
            foreach ($entries as ['offset' => $offset, 'message' => $message, 'headers' => $headers]) {
                $id = $message->id();
                if (isset($seen[$id])) {
                    $problems[] = 'duplicate '.$id;
                }
                $seen[$id] = true;
                if (($expected[$id] ?? null) !== $index) {
                    $problems[] = \sprintf('%s found on partition %d, expected %s', $id, $index, $expected[$id] ?? 'none');
                }
                if ($message->seq <= ($lastSeq[$message->key] ?? 0)) {
                    $problems[] = \sprintf('%s out of order on partition %d', $id, $index);
                }
                if ($offset <= $previousOffset) {
                    $problems[] = \sprintf('offset %d after %d on partition %d', $offset, $previousOffset, $index);
                }
                $lastSeq[$message->key] = $message->seq;
                $previousOffset = $offset;
                if ('amqp091' === $message->via) {
                    ++$fromAmqp;
                    $headersOk += (int) (($headers['key'] ?? null) === $message->key);
                }
            }
            $lastOffsets[$index] = $previousOffset;
        }
        $missing = \count(array_diff_key($expected, $seen));
        if ($missing > 0) {
            $problems[] = $missing.' messages missing';
        }
        if ($headersOk !== $fromAmqp) {
            $problems[] = \sprintf('%d/%d AMQP 0.9.1 messages kept their headers', $headersOk, $fromAmqp);
        }

        return [
            [] === $problems ? Status::Pass : Status::Fail,
            \sprintf('%d/%d messages read from offset first, split %s; every key on its hash partition, per-key order kept, offsets increasing, no duplicates; %d AMQP 0.9.1-published messages read as AMQP 1.0 with headers → application-properties%s',
                $total, \count($expected), $this->split(array_map(\count(...), $received)), $fromAmqp,
                [] === $problems ? '' : ' — PROBLEMS: '.implode('; ', \array_slice(array_unique($problems), 0, 5))),
        ];
    }

    /**
     * Reads every partition over AMQP 0.9.1 (x-stream-offset=first), as an existing AMQP consumer would.
     *
     * @param list<string>       $partitions
     * @param array<string, int> $expected
     */
    private function consumeAmqp(array $partitions, array $expected, float $timeout): array
    {
        $expectedCounts = array_count_values($expected);
        $counts = array_fill(0, \count($partitions), 0);
        $fromStream = $propertiesOk = 0;
        $connection = $this->rabbitMq->amqp();
        try {
            foreach ($partitions as $index => $partition) {
                $channel = $connection->channel();
                $channel->basic_qos(0, 100, false); // streams require a prefetch
                $channel->basic_consume($partition, '', false, false, false, false, static function (AMQPMessage $amqp) use ($index, &$counts, &$fromStream, &$propertiesOk) {
                    $message = DemoMessage::fromBody($amqp->getBody());
                    ++$counts[$index];
                    if ('stream' === $message->via) {
                        ++$fromStream;
                        $propertiesOk += (int) ($amqp->has('content_type') && 'application/json' === $amqp->get('content_type')
                            && $amqp->has('message_id') && $message->id() === $amqp->get('message_id'));
                    }
                    $amqp->ack();
                }, null, new AMQPTable(['x-stream-offset' => 'first']));

                $deadline = microtime(true) + $timeout;
                while ($counts[$index] < ($expectedCounts[$index] ?? 0) && microtime(true) < $deadline) {
                    try {
                        $channel->wait(null, false, 0.5);
                    } catch (AMQPTimeoutException) {
                    }
                }
                $channel->close();
            }
        } finally {
            $connection->close();
        }

        $ok = array_sum($counts) === \count($expected) && $propertiesOk === $fromStream;
        foreach ($expectedCounts as $index => $count) {
            $ok = $ok && $counts[$index] === $count;
        }

        return [
            $ok ? Status::Pass : Status::Fail,
            \sprintf('basic.consume with x-stream-offset=first: %d/%d messages, split %s; %d/%d stream-published messages arrived with content_type and message_id',
                array_sum($counts), \count($expected), $this->split($counts), $propertiesOk, $fromStream),
        ];
    }

    private function offsetTracking(string $partition, int $offset): array
    {
        $reference = 'poc-verify-tracking';
        $connection = $this->rabbitMq->stream('verify-tracking');
        try {
            $before = $connection->queryOffset($reference, $partition);
            $connection->storeOffset($reference, $partition, $offset);
            $deadline = microtime(true) + 5; // the store is asynchronous on the broker side
            while (($after = $connection->queryOffset($reference, $partition)) !== $offset && microtime(true) < $deadline) {
                usleep(100_000);
            }
        } finally {
            $connection->close();
        }

        return [
            $after === $offset ? Status::Pass : Status::Fail,
            \sprintf('StoreOffset(%s, %s, %d) then QueryOffset → %s (before: %s)', $reference, $partition, $offset, $after ?? 'none', $before ?? 'none'),
        ];
    }

    /**
     * @param list<string>               $partitions
     * @param array<string, int>         $expected
     * @param list<SingleActiveConsumer> $members
     */
    private function runSingleActiveConsumer(VerifyOptions $o, string $name, array $partitions, DemoMessageFactory $factory, ?SuperStreamProducer $producer, array &$expected, array &$members): void
    {
        $group = 'poc-verify-group';
        $n = \count($partitions);
        $owners = static function (array $members) use ($n): array {
            $owners = array_fill(0, $n, []);
            foreach ($members as $member) {
                foreach ($member->activePartitions() as $partition) {
                    $owners[$partition][] = $member->name;
                }
            }

            return $owners;
        };
        $describe = static fn (array $owners) => implode(', ', array_map(static fn (int $i, array $names) => \sprintf('p%d→%s', $i, implode('+', $names) ?: 'nobody'), array_keys($owners), $owners));
        $publishWave = function () use ($factory, $producer, $o, $n, &$expected): array {
            $wave = $factory->next($o->waveMessages, 'stream');
            $result = $producer?->send($wave, $o->timeout);
            if (null === $result || $result['confirmed'] !== $result['sent']) {
                throw new \RuntimeException('wave publish not confirmed');
            }
            foreach ($wave as $message) {
                $expected[$message->id()] = HashRouting::partitionIndex($message->key, $n);
            }

            return $wave;
        };

        $a = $b = null;
        $this->check('sac.single-member', function () use (&$a, &$members, $name, $partitions, $group, $n, $owners, $describe) {
            $a = new SingleActiveConsumer('A', $this->rabbitMq->stream('verify-sac-A'), $name, $partitions, $group);
            $members[] = $a;
            $a->join();
            $this->settle([$a], static fn () => \count($a->activePartitions()) === $n, 1.0);

            return [\count($a->activePartitions()) === $n ? Status::Pass : Status::Fail, \sprintf('group "%s" with one member: %s', $group, $describe($owners([$a])))];
        }, critical: true);

        $this->check('sac.rebalance', function () use (&$a, &$b, &$members, $name, $partitions, $group, $owners, $describe, $publishWave, $o) {
            $b = new SingleActiveConsumer('B', $this->rabbitMq->stream('verify-sac-B'), $name, $partitions, $group);
            $members[] = $b;
            $b->join();
            $balanced = static function () use ($a, $b, $owners) {
                foreach ($owners([$a, $b]) as $names) {
                    if (1 !== \count($names)) {
                        return false;
                    }
                }

                return [] !== $a->activePartitions() && [] !== $b->activePartitions();
            };
            $this->settle([$a, $b], $balanced, 1.0);
            $assignment = $owners([$a, $b]);
            if (!$balanced()) {
                return [Status::Fail, 'after B joined: '.$describe($assignment)];
            }

            // New messages must go to whoever owns their partition, and only to them.
            $wave = $publishWave();
            $this->drain([$a, $b], static fn () => [] === array_diff(array_map(static fn (DemoMessage $m) => $m->id(), $wave), array_keys($a->processed + $b->processed)), $o->timeout);
            $wrong = 0;
            $byMember = ['A' => 0, 'B' => 0];
            foreach ($wave as $message) {
                foreach ([$a, $b] as $member) {
                    if (isset($member->processed[$message->id()])) {
                        ++$byMember[$member->name];
                        $owner = $assignment[$member->processedFrom[$message->id()]][0];
                        $wrong += (int) ($owner !== $member->name);
                    }
                }
            }

            return [
                0 === $wrong && array_sum($byMember) === \count($wave) ? Status::Pass : Status::Fail,
                \sprintf('B joined → %s; new wave of %d: A consumed %d, B consumed %d, %d delivered to an inactive member',
                    $describe($assignment), \count($wave), $byMember['A'], $byMember['B'], $wrong),
            ];
        });

        $this->check('sac.failover', function () use (&$a, &$b, $owners, $describe, $publishWave, $n, $o) {
            $start = microtime(true);
            $a->leave();
            $this->settle([$b], static fn () => \count($b->activePartitions()) === $n, 0.5);
            $takeover = (microtime(true) - $start) * 1000;
            if (\count($b->activePartitions()) !== $n) {
                return [Status::Fail, 'after A left: '.$describe($owners([$b]))];
            }
            $wave = $publishWave();
            $this->drain([$b], static fn () => [] === array_diff(array_map(static fn (DemoMessage $m) => $m->id(), $wave), array_keys($b->processed)), $o->timeout);
            $consumed = \count(array_intersect_key($b->processed, array_flip(array_map(static fn (DemoMessage $m) => $m->id(), $wave))));

            return [
                $consumed === \count($wave) ? Status::Pass : Status::Fail,
                \sprintf('A left (offsets stored) → %s within %.0f ms; B consumed %d/%d of a new wave', $describe($owners([$b])), $takeover, $consumed, \count($wave)),
            ];
        });

        $this->check('sac.delivery-guarantee', function () use (&$a, &$b, &$expected, $o) {
            $this->drain([$b], static fn () => [] === array_diff_key($expected, $a->processed + $b->processed), $o->timeout);
            $missing = \count(array_diff_key($expected, $a->processed + $b->processed));
            $duplicates = 0;
            foreach (array_keys($expected) as $id) {
                $duplicates += max(0, ($a->processed[$id] ?? 0) + ($b->processed[$id] ?? 0) - 1);
            }
            $status = $missing > 0 ? Status::Fail : (0 === $duplicates ? Status::Pass : Status::Warn);

            return [$status, \sprintf('group consumed %d/%d messages across rebalance + failover (A %d, B %d), %d re-delivered%s',
                \count($expected) - $missing, \count($expected), \count($a->processed), \count($b->processed), $duplicates,
                0 === $duplicates ? ': partitions handed over at the stored offset' : ' (at-least-once: an offset was stored late)')];
        });
    }

    /**
     * Polls until consumer updates stop for $quietSeconds and $done() holds, or the timeout.
     *
     * @param list<SingleActiveConsumer> $members
     */
    private function settle(array $members, \Closure $done, float $quietSeconds, float $timeout = 15.0): void
    {
        $deadline = microtime(true) + $timeout;
        $updates = -1;
        $lastChange = microtime(true);
        while (microtime(true) < $deadline) {
            foreach ($members as $member) {
                $member->poll(0.05);
            }
            $now = array_sum(array_map(static fn (SingleActiveConsumer $m) => $m->consumerUpdates, $members));
            if ($now !== $updates) {
                [$updates, $lastChange] = [$now, microtime(true)];
            }
            if (microtime(true) - $lastChange >= $quietSeconds && $done()) {
                return;
            }
        }
    }

    /** @param list<SingleActiveConsumer> $members */
    private function drain(array $members, \Closure $done, float $timeout): void
    {
        $deadline = microtime(true) + $timeout;
        while (!$done() && microtime(true) < $deadline) {
            foreach ($members as $member) {
                $member->poll(0.05);
            }
        }
    }

    private function tcp(string $host, int $port): string
    {
        $socket = @stream_socket_client(\sprintf('tcp://%s:%d', $host, $port), $errno, $error, 3.0);
        if (false === $socket) {
            throw new \RuntimeException(\sprintf('cannot connect to %s:%d: %s', $host, $port, $error ?: 'error '.$errno));
        }
        fclose($socket);

        return \sprintf('%s:%d reachable', $host, $port);
    }

    /** @param array<int, int> $counts */
    private function split(array $counts): string
    {
        return implode('/', $counts);
    }

    /** @param \Closure(): (array{0: Status, 1: string}|string) $check */
    private function check(string $name, \Closure $check, bool $critical = false, bool $force = false): void
    {
        if ($this->aborted && !$force) {
            $this->record(new CheckResult($name, Status::Skip, 'skipped: an earlier critical check failed', 0));

            return;
        }

        $start = microtime(true);
        try {
            $outcome = $check();
            [$status, $detail] = \is_array($outcome) ? $outcome : [Status::Pass, $outcome];
        } catch (\Throwable $e) {
            [$status, $detail] = [Status::Fail, \sprintf('%s: %s', (new \ReflectionClass($e))->getShortName(), $e->getMessage())];
        }
        $this->record(new CheckResult($name, $status, $detail, (microtime(true) - $start) * 1000));
        if ($critical && Status::Fail === $status) {
            $this->aborted = true;
        }
    }

    private function record(CheckResult $result): void
    {
        $this->results[] = $result;
        $this->listener?->__invoke($result);
    }

    private function start(?\Closure $listener): void
    {
        $this->results = [];
        $this->aborted = false;
        $this->listener = $listener;
    }
}
