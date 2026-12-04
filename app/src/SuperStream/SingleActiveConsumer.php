<?php

namespace App\SuperStream;

use App\Stream\OffsetSpec;
use App\Stream\StreamConnection;

/**
 * One member of a single-active-consumer group on a super stream.
 *
 * It subscribes to every partition; the broker activates exactly one member per
 * partition and moves partitions when members join or leave. On deactivation the
 * member stores its offset on the broker; on activation it resumes from the
 * stored offset, so a partition moves between members without re-reading.
 */
final class SingleActiveConsumer
{
    /** @var array<int, bool> partition index => active */
    private array $active = [];
    /** @var array<int, int> partition index => last processed offset */
    private array $lastOffset = [];
    /** @var array<string, int> message id => times processed */
    public array $processed = [];
    /** @var array<string, int> message id => partition index it was processed from */
    public array $processedFrom = [];
    public int $consumerUpdates = 0;

    /**
     * @param list<string>                                                     $partitions
     * @param (\Closure(self, int $partition, int $offset, DemoMessage): void)|null $onMessage
     * @param (\Closure(self, int $partition, bool $active, string $from): void)|null $onUpdate
     */
    public function __construct(
        public readonly string $name,
        private readonly StreamConnection $connection,
        private readonly string $superStream,
        private readonly array $partitions,
        private readonly string $group,
        private readonly ?\Closure $onMessage = null,
        private readonly ?\Closure $onUpdate = null,
    ) {
    }

    public function join(): void
    {
        $this->connection->onConsumerUpdate(function (int $partition, bool $active): OffsetSpec {
            ++$this->consumerUpdates;
            $this->active[$partition] = $active;
            $stream = $this->partitions[$partition];

            if (!$active) {
                if (isset($this->lastOffset[$partition])) {
                    $this->connection->storeOffset($this->group, $stream, $this->lastOffset[$partition]);
                }
                $this->onUpdate?->__invoke($this, $partition, false, 'stored offset '.($this->lastOffset[$partition] ?? 'none'));

                return OffsetSpec::none();
            }

            $stored = $this->connection->queryOffset($this->group, $stream);
            $offset = null === $stored ? OffsetSpec::first() : OffsetSpec::offset($stored + 1);
            $this->onUpdate?->__invoke($this, $partition, true, (string) $offset);

            return $offset;
        });

        foreach ($this->partitions as $index => $stream) {
            $this->connection->subscribe($index, $stream, OffsetSpec::first(), function (int $offset, string $raw) use ($index): void {
                $message = DemoMessage::fromAmqp10($raw);
                $this->lastOffset[$index] = $offset;
                $this->processed[$message->id()] = ($this->processed[$message->id()] ?? 0) + 1;
                $this->processedFrom[$message->id()] = $index;
                $this->onMessage?->__invoke($this, $index, $offset, $message);
            }, [
                'single-active-consumer' => 'true',
                'super-stream' => $this->superStream,
                'name' => $this->group,
            ]);
        }
    }

    public function poll(float $seconds): void
    {
        if ($this->connection->isOpen()) {
            $this->connection->pollOnce($seconds);
        }
    }

    /** @return list<int> partition indexes this member is active on */
    public function activePartitions(): array
    {
        return array_keys(array_filter($this->active));
    }

    public function storeOffsets(): void
    {
        foreach ($this->activePartitions() as $partition) {
            if (isset($this->lastOffset[$partition])) {
                $this->connection->storeOffset($this->group, $this->partitions[$partition], $this->lastOffset[$partition]);
            }
        }
    }

    /** Graceful shutdown: commit offsets, then disconnect so the broker hands the partitions over. */
    public function leave(): void
    {
        if ($this->connection->isOpen()) {
            $this->storeOffsets();
            $this->connection->close();
        }
        $this->active = [];
    }
}
