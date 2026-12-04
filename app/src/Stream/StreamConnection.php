<?php

namespace App\Stream;

use App\Stream\Protocol\ByteReader;
use App\Stream\Protocol\Command;
use App\Stream\Protocol\ResponseCode;
use App\Stream\Protocol\Wire;

/**
 * Minimal, synchronous client for the RabbitMQ stream protocol (port 5552).
 *
 * Covers what a super stream needs: create/delete super streams, partition and
 * route lookups, metadata, publishing with confirms, consuming with credit flow,
 * server-side offset tracking and single active consumer (consumer updates).
 * There is no maintained PHP client for this protocol, hence this POC-sized one.
 *
 * @see https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbitmq_stream/docs/PROTOCOL.adoc
 */
final class StreamConnection
{
    private const CLIENT_MAX_FRAME = 1048576;
    private const CLIENT_HEARTBEAT = 60;

    private string $readBuffer = '';
    private int $correlationId = 0;
    private int $frameMax = self::CLIENT_MAX_FRAME;
    private int $heartbeat = self::CLIENT_HEARTBEAT;
    private float $lastWriteAt;
    private bool $open = true;
    /** @var array{0: int, 1: int}|null frame max and heartbeat proposed by the server */
    private ?array $tune = null;
    /** @var array<string, string> */
    private array $serverProperties = [];
    /** @var array<string, string> */
    private array $connectionProperties = [];
    /** @var array<int, ByteReader> responses received, by correlation id */
    private array $responses = [];
    /** @var array<int, array{handler: \Closure(int, string, int): void, min: int}> */
    private array $subscriptions = [];
    /** @var array<int, int> publisher id => confirmed message count */
    private array $confirmed = [];
    /** @var array<int, array<int, int>> publisher id => [publishing id => error code] */
    private array $publishErrors = [];
    /** @var list<string> streams the server reported as changed (deleted, leader moved) */
    private array $metadataUpdates = [];
    /** @var (\Closure(int, bool): OffsetSpec)|null */
    private ?\Closure $consumerUpdateHandler = null;

    /** @param resource $socket */
    private function __construct(private $socket, private readonly float $timeout)
    {
        $this->lastWriteAt = microtime(true);
    }

    public static function connect(string $host, int $port, string $user, string $password, string $vhost = '/', string $connectionName = 'symfony-super-stream-poc', float $timeout = 10.0): self
    {
        $socket = @stream_socket_client(\sprintf('tcp://%s:%d', $host, $port), $errno, $error, $timeout);
        if (false === $socket) {
            throw new StreamException(\sprintf('Cannot connect to %s:%d: %s', $host, $port, $error ?: 'error '.$errno));
        }
        stream_set_blocking($socket, false);

        $connection = new self($socket, $timeout);
        try {
            $connection->handshake($user, $password, $vhost, $connectionName);
        } catch (\Throwable $e) {
            $connection->disconnect();
            throw $e;
        }

        return $connection;
    }

    /** @return array<string, string> peer properties of the server (product, version, ...) */
    public function serverProperties(): array
    {
        return $this->serverProperties;
    }

    /** @return array<string, string> connection properties returned by Open (advertised_host, advertised_port) */
    public function connectionProperties(): array
    {
        return $this->connectionProperties;
    }

    public function frameMax(): int
    {
        return $this->frameMax;
    }

    public function heartbeat(): int
    {
        return $this->heartbeat;
    }

    public function isOpen(): bool
    {
        return $this->open;
    }

    /**
     * @param list<string>          $partitions  partition stream names, in partition order
     * @param list<string>          $bindingKeys one binding key per partition
     * @param array<string, string> $arguments   stream arguments, e.g. max-length-bytes
     */
    public function createSuperStream(string $name, array $partitions, array $bindingKeys, array $arguments = []): void
    {
        $this->request(Command::CREATE_SUPER_STREAM, Wire::string($name).Wire::stringArray($partitions).Wire::stringArray($bindingKeys).Wire::stringMap($arguments));
    }

    /** @return bool false when the super stream did not exist */
    public function deleteSuperStream(string $name): bool
    {
        $response = $this->request(Command::DELETE_SUPER_STREAM, Wire::string($name), [ResponseCode::OK, ResponseCode::STREAM_DOES_NOT_EXIST]);

        return ResponseCode::OK === $response->code;
    }

    /** @return list<string> partition streams of a super stream, in order */
    public function partitions(string $superStream): array
    {
        return $this->request(Command::PARTITIONS, Wire::string($superStream))->reader->stringArray();
    }

    /** @return list<string> partitions bound to a routing key (key-based routing) */
    public function route(string $routingKey, string $superStream): array
    {
        return $this->request(Command::ROUTE, Wire::string($routingKey).Wire::string($superStream))->reader->stringArray();
    }

    /**
     * @param list<string> $streams
     *
     * @return array<string, array{code: int, leader: array{host: string, port: int}|null, replicas: int}>
     */
    public function metadata(array $streams): array
    {
        $reader = $this->request(Command::METADATA, Wire::stringArray($streams), withResponseCode: false)->reader;

        $brokers = [];
        for ($i = 0, $count = $reader->i32(); $i < $count; ++$i) {
            $reference = $reader->u16();
            $brokers[$reference] = ['host' => (string) $reader->string(), 'port' => $reader->u32()];
        }

        $metadata = [];
        for ($i = 0, $count = $reader->i32(); $i < $count; ++$i) {
            $stream = (string) $reader->string();
            $code = $reader->u16();
            $leader = $reader->u16();
            $replicas = $reader->i32();
            for ($j = 0; $j < $replicas; ++$j) {
                $reader->u16();
            }
            $metadata[$stream] = ['code' => $code, 'leader' => $brokers[$leader] ?? null, 'replicas' => $replicas];
        }

        return $metadata;
    }

    /** @return array<string, int> e.g. first_chunk_id, committed_chunk_id */
    public function streamStats(string $stream): array
    {
        $reader = $this->request(Command::STREAM_STATS, Wire::string($stream))->reader;
        $stats = [];
        for ($i = 0, $count = $reader->i32(); $i < $count; ++$i) {
            $stats[(string) $reader->string()] = $reader->i64();
        }

        return $stats;
    }

    /** A non-empty $reference enables broker-side deduplication on publishing ids. */
    public function declarePublisher(int $publisherId, string $stream, string $reference = ''): void
    {
        // The broker reads string lengths as unsigned: "no reference" is an empty string, not a null (-1) one.
        $this->request(Command::DECLARE_PUBLISHER, Wire::u8($publisherId).Wire::string($reference).Wire::string($stream));
        $this->confirmed[$publisherId] = 0;
        $this->publishErrors[$publisherId] = [];
    }

    public function deletePublisher(int $publisherId): void
    {
        $this->request(Command::DELETE_PUBLISHER, Wire::u8($publisherId));
    }

    /**
     * Sends messages in as few frames as the negotiated frame size allows. Confirms arrive asynchronously.
     *
     * @param array<int, string> $messages publishing id (strictly increasing per publisher) => AMQP 1.0 encoded message
     */
    public function publish(int $publisherId, array $messages): void
    {
        $limit = $this->frameMax - 32;
        $batch = '';
        $count = 0;
        foreach ($messages as $publishingId => $message) {
            $entry = Wire::u64($publishingId).Wire::bytes($message);
            if ($count > 0 && \strlen($batch) + \strlen($entry) > $limit) {
                $this->writeFrame(Command::PUBLISH, Wire::u8($publisherId).Wire::u32($count).$batch);
                $batch = '';
                $count = 0;
            }
            $batch .= $entry;
            ++$count;
        }
        if ($count > 0) {
            $this->writeFrame(Command::PUBLISH, Wire::u8($publisherId).Wire::u32($count).$batch);
        }
    }

    /**
     * Waits until the broker confirmed or rejected $expected messages of a publisher.
     *
     * @return array{confirmed: int, errors: array<int, int>}
     */
    public function awaitConfirms(int $publisherId, int $expected, float $timeout): array
    {
        $deadline = microtime(true) + $timeout;
        while (($this->confirmed[$publisherId] ?? 0) + \count($this->publishErrors[$publisherId] ?? []) < $expected) {
            $remaining = $deadline - microtime(true);
            if ($remaining <= 0) {
                break;
            }
            $this->pollOnce($remaining);
        }

        return ['confirmed' => $this->confirmed[$publisherId] ?? 0, 'errors' => $this->publishErrors[$publisherId] ?? []];
    }

    /**
     * @param \Closure(int $offset, string $message, int $chunkTimestampMs): void $onMessage
     * @param array<string, string>                                               $properties e.g. single active consumer settings
     */
    public function subscribe(int $subscriptionId, string $stream, OffsetSpec $offset, \Closure $onMessage, array $properties = [], int $initialCredit = 10): void
    {
        $this->subscriptions[$subscriptionId] = ['handler' => $onMessage, 'min' => $offset->minimumOffset()];
        try {
            $this->request(Command::SUBSCRIBE, Wire::u8($subscriptionId).Wire::string($stream).$offset->encode().Wire::u16($initialCredit).Wire::stringMap($properties));
        } catch (StreamException $e) {
            unset($this->subscriptions[$subscriptionId]);
            throw $e;
        }
    }

    public function unsubscribe(int $subscriptionId): void
    {
        $this->request(Command::UNSUBSCRIBE, Wire::u8($subscriptionId));
        unset($this->subscriptions[$subscriptionId]);
    }

    /**
     * Called when the broker activates or deactivates a single active consumer.
     * The handler returns where an activated consumer resumes; it may call queryOffset()/storeOffset().
     *
     * @param \Closure(int $subscriptionId, bool $active): OffsetSpec $handler
     */
    public function onConsumerUpdate(\Closure $handler): void
    {
        $this->consumerUpdateHandler = $handler;
    }

    /** Server-side offset tracking. Fire-and-forget: the protocol has no response for it. */
    public function storeOffset(string $reference, string $stream, int $offset): void
    {
        $this->writeFrame(Command::STORE_OFFSET, Wire::string($reference).Wire::string($stream).Wire::u64($offset));
    }

    public function queryOffset(string $reference, string $stream): ?int
    {
        $response = $this->request(Command::QUERY_OFFSET, Wire::string($reference).Wire::string($stream), [ResponseCode::OK, ResponseCode::NO_OFFSET]);

        return ResponseCode::OK === $response->code ? $response->reader->u64() : null;
    }

    /** @return list<string> streams reported changed by the broker since the last call */
    public function drainMetadataUpdates(): array
    {
        [$updates, $this->metadataUpdates] = [$this->metadataUpdates, []];

        return $updates;
    }

    /** Processes incoming frames (deliveries, confirms, consumer updates) for $seconds. */
    public function poll(float $seconds): void
    {
        $deadline = microtime(true) + $seconds;
        while (($remaining = $deadline - microtime(true)) > 0) {
            $this->pollOnce($remaining);
        }
    }

    /** Waits up to $maxWait seconds for one frame and processes it. */
    public function pollOnce(float $maxWait): bool
    {
        $frame = $this->readFrame(microtime(true) + $maxWait);
        if (null === $frame) {
            return false;
        }
        $this->dispatch(...$frame);

        return true;
    }

    public function close(): void
    {
        if (!$this->open) {
            return;
        }
        try {
            $this->request(Command::CLOSE, Wire::u16(ResponseCode::OK).Wire::string('OK'));
        } catch (StreamException) {
            // closing anyway
        }
        $this->disconnect();
    }

    private function handshake(string $user, string $password, string $vhost, string $connectionName): void
    {
        $this->serverProperties = $this->request(Command::PEER_PROPERTIES, Wire::stringMap([
            'product' => 'symfony-super-stream-poc',
            'platform' => 'PHP '.\PHP_VERSION,
            'connection_name' => $connectionName,
        ]))->reader->stringMap();

        $mechanisms = $this->request(Command::SASL_HANDSHAKE)->reader->stringArray();
        if (!\in_array('PLAIN', $mechanisms, true)) {
            throw new StreamException('Broker does not offer SASL PLAIN, only: '.implode(', ', $mechanisms));
        }
        $this->request(Command::SASL_AUTHENTICATE, Wire::string('PLAIN').Wire::bytes("\0".$user."\0".$password));

        $deadline = microtime(true) + $this->timeout;
        while (null === $this->tune) {
            $frame = $this->readFrame($deadline) ?? throw new StreamException('Timeout waiting for Tune from the broker');
            $this->dispatch(...$frame);
        }
        [$serverFrameMax, $serverHeartbeat] = $this->tune;
        $this->frameMax = 0 === $serverFrameMax ? self::CLIENT_MAX_FRAME : min($serverFrameMax, self::CLIENT_MAX_FRAME);
        $this->heartbeat = 0 === $serverHeartbeat ? self::CLIENT_HEARTBEAT : min($serverHeartbeat, self::CLIENT_HEARTBEAT);
        $this->writeFrame(Command::TUNE, Wire::u32($this->frameMax).Wire::u32($this->heartbeat));

        $this->connectionProperties = $this->request(Command::OPEN, Wire::string($vhost))->reader->stringMap();
    }

    /** @param list<int> $acceptedCodes */
    private function request(int $key, string $payload = '', array $acceptedCodes = [ResponseCode::OK], bool $withResponseCode = true): Response
    {
        $correlationId = ++$this->correlationId;
        $this->writeFrame($key, Wire::u32($correlationId).$payload);

        $deadline = microtime(true) + $this->timeout;
        while (!isset($this->responses[$correlationId])) {
            $frame = $this->readFrame($deadline) ?? throw new StreamException(\sprintf('Timeout waiting for the response to command 0x%04x', $key));
            $this->dispatch(...$frame);
        }
        $reader = $this->responses[$correlationId];
        unset($this->responses[$correlationId]);

        $code = $withResponseCode ? $reader->u16() : ResponseCode::OK;
        if (!\in_array($code, $acceptedCodes, true)) {
            throw new StreamException(\sprintf('Command 0x%04x failed: %s', $key, ResponseCode::describe($code)));
        }

        return new Response($code, $reader);
    }

    private function dispatch(int $key, ByteReader $reader): void
    {
        if (($key & Command::RESPONSE_FLAG) && Command::CREDIT !== ($key & ~Command::RESPONSE_FLAG)) {
            $this->responses[$reader->u32()] = $reader;

            return;
        }

        switch ($key) {
            case Command::DELIVER:
                $this->handleDelivery($reader);
                break;
            case Command::PUBLISH_CONFIRM:
                $publisherId = $reader->u8();
                $this->confirmed[$publisherId] = ($this->confirmed[$publisherId] ?? 0) + $reader->i32();
                break;
            case Command::PUBLISH_ERROR:
                $publisherId = $reader->u8();
                for ($i = 0, $count = $reader->i32(); $i < $count; ++$i) {
                    $publishingId = $reader->u64();
                    $this->publishErrors[$publisherId][$publishingId] = $reader->u16();
                }
                break;
            case Command::CONSUMER_UPDATE:
                $this->handleConsumerUpdate($reader);
                break;
            case Command::METADATA_UPDATE:
                $reader->u16();
                $this->metadataUpdates[] = (string) $reader->string();
                break;
            case Command::TUNE:
                $this->tune = [$reader->u32(), $reader->u32()];
                break;
            case Command::CLOSE:
                $correlationId = $reader->u32();
                $code = $reader->u16();
                $reason = (string) $reader->string();
                $this->writeFrame(Command::CLOSE | Command::RESPONSE_FLAG, Wire::u32($correlationId).Wire::u16(ResponseCode::OK));
                $this->disconnect();
                throw new StreamException(\sprintf('Broker closed the connection: %s (%s)', $reason, ResponseCode::describe($code)));
            case Command::CREDIT | Command::RESPONSE_FLAG:
                // only sent on error, e.g. credit for a subscription that is gone
                break;
            case Command::HEARTBEAT:
            default:
                break;
        }
    }

    private function handleDelivery(ByteReader $reader): void
    {
        $subscriptionId = $reader->u8();
        // Osiris chunk header
        $reader->u8(); // magic + version
        $chunkType = $reader->u8();
        $entries = $reader->u16();
        $reader->u32(); // number of records
        $timestamp = $reader->i64();
        $reader->u64(); // epoch
        $offset = $reader->u64(); // offset of the first record in the chunk
        $reader->i32(); // CRC
        $reader->u32(); // data length
        $reader->u32(); // trailer length
        $bloomFilterSize = $reader->u8();
        $reader->skip(3); // reserved
        $reader->skip($bloomFilterSize);

        $subscription = $this->subscriptions[$subscriptionId] ?? null;
        for ($i = 0; 0 === $chunkType && $i < $entries; ++$i) {
            foreach ($this->readEntry($reader) as $record) {
                if (null !== $subscription && $offset >= $subscription['min']) {
                    ($subscription['handler'])($offset, $record, $timestamp);
                }
                ++$offset;
            }
        }

        if (isset($this->subscriptions[$subscriptionId])) {
            $this->writeFrame(Command::CREDIT, Wire::u8($subscriptionId).Wire::u16(1));
        }
    }

    /** @return list<string> the records of one chunk entry: a single message or an uncompressed sub-batch */
    private function readEntry(ByteReader $reader): array
    {
        $size = $reader->u32();
        if (0 === ($size & 0x80000000)) {
            return [$reader->raw($size)];
        }

        // sub-entry batch: flag bit, 3 bits compression, 4 reserved, uint16 record count,
        // uint32 uncompressed length (its first byte is already in $size), uint32 length
        $compression = ($size >> 28) & 0x07;
        $records = ($size >> 8) & 0xFFFF;
        $reader->skip(3);
        $data = $reader->raw($reader->u32());
        if (0 !== $compression) {
            throw new StreamException('Compressed sub-entry batches are not supported by this POC client');
        }

        $batch = new ByteReader($data);
        $messages = [];
        for ($i = 0; $i < $records; ++$i) {
            $messages[] = $batch->raw($batch->u32());
        }

        return $messages;
    }

    private function handleConsumerUpdate(ByteReader $reader): void
    {
        $correlationId = $reader->u32();
        $subscriptionId = $reader->u8();
        $active = 1 === $reader->u8();

        $offset = null !== $this->consumerUpdateHandler
            ? ($this->consumerUpdateHandler)($subscriptionId, $active)
            : OffsetSpec::next();
        if (!$active) {
            $offset = OffsetSpec::none();
        } elseif (isset($this->subscriptions[$subscriptionId])) {
            $this->subscriptions[$subscriptionId]['min'] = $offset->minimumOffset();
        }

        $this->writeFrame(
            Command::CONSUMER_UPDATE | Command::RESPONSE_FLAG,
            Wire::u32($correlationId).Wire::u16(ResponseCode::OK).$offset->encode(),
        );
    }

    /** Writes key + version + payload; requests carry their correlation id at the start of $payload. */
    private function writeFrame(int $key, string $payload): void
    {
        if (!$this->open) {
            throw new StreamException('Connection is closed');
        }

        $frame = Wire::u16($key).Wire::u16(Command::VERSION_1).$payload;
        $data = Wire::u32(\strlen($frame)).$frame;
        $deadline = microtime(true) + $this->timeout;
        while ('' !== $data) {
            $written = @fwrite($this->socket, $data);
            if (false === $written) {
                $this->disconnect();
                throw new StreamException('Write to the broker failed');
            }
            $data = (string) substr($data, $written);
            if ('' !== $data) {
                $read = null;
                $write = [$this->socket];
                $except = null;
                if (microtime(true) > $deadline || false === @stream_select($read, $write, $except, 0, 100000)) {
                    throw new StreamException('Timeout writing to the broker');
                }
            }
        }
        $this->lastWriteAt = microtime(true);
    }

    /** @return array{0: int, 1: ByteReader}|null key and payload reader (after the version), or null on timeout */
    private function readFrame(float $deadline): ?array
    {
        while (true) {
            if (\strlen($this->readBuffer) >= 4) {
                $size = unpack('N', $this->readBuffer)[1];
                if (\strlen($this->readBuffer) >= 4 + $size) {
                    $frame = new ByteReader(substr($this->readBuffer, 4, $size));
                    $this->readBuffer = substr($this->readBuffer, 4 + $size);
                    $key = $frame->u16();
                    $frame->u16(); // version

                    return [$key, $frame];
                }
            }

            $remaining = $deadline - microtime(true);
            if ($remaining <= 0) {
                return null;
            }
            if (!$this->open) {
                throw new StreamException('Connection is closed');
            }

            if ($this->heartbeat > 0 && microtime(true) - $this->lastWriteAt >= $this->heartbeat / 2) {
                $this->writeFrame(Command::HEARTBEAT, '');
            }

            $wait = $this->heartbeat > 0 ? min($remaining, $this->heartbeat / 2) : $remaining;
            $read = [$this->socket];
            $write = null;
            $except = null;
            $ready = @stream_select($read, $write, $except, (int) $wait, (int) (fmod($wait, 1) * 1_000_000));
            if (false === $ready) {
                throw new StreamException('stream_select() failed');
            }
            if (0 === $ready) {
                continue;
            }

            $data = fread($this->socket, 65536);
            if (false === $data || '' === $data) {
                if (feof($this->socket)) {
                    $this->disconnect();
                    throw new StreamException('Connection closed by the broker');
                }
                continue;
            }
            $this->readBuffer .= $data;
        }
    }

    private function disconnect(): void
    {
        if ($this->open) {
            $this->open = false;
            @fclose($this->socket);
        }
    }

    public function __destruct()
    {
        $this->disconnect();
    }
}
