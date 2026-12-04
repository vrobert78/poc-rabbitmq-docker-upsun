<?php

namespace App\SuperStream;

use App\Stream\HashRouting;
use App\Stream\StreamConnection;

/**
 * Publishes to a super stream over the stream protocol: one publisher per partition,
 * partition chosen by hashing the routing key (the official clients' default strategy).
 */
final class SuperStreamProducer
{
    /** @var array<int, int> partition index => last publishing id = messages sent */
    private array $sent = [];

    /** @param list<string> $partitions */
    public function __construct(private readonly StreamConnection $connection, private readonly array $partitions)
    {
        foreach ($partitions as $index => $partition) {
            $connection->declarePublisher($index, $partition);
            $this->sent[$index] = 0;
        }
    }

    /**
     * Sends and waits for the broker to confirm.
     *
     * @param list<DemoMessage> $messages
     *
     * @return array{sent: int, confirmed: int, errors: int, per_partition: array<int, int>}
     */
    public function send(array $messages, float $timeout = 15.0): array
    {
        $batches = [];
        foreach ($messages as $message) {
            $index = HashRouting::partitionIndex($message->key, \count($this->partitions));
            $batches[$index][++$this->sent[$index]] = $message->toAmqp10();
        }
        foreach ($batches as $index => $batch) {
            $this->connection->publish($index, $batch);
        }

        $confirmed = $errors = 0;
        foreach ($this->sent as $index => $sent) {
            $result = $this->connection->awaitConfirms($index, $sent, $timeout);
            $confirmed += $result['confirmed'];
            $errors += \count($result['errors']);
        }
        ksort($batches);

        return [
            'sent' => array_sum($this->sent),
            'confirmed' => $confirmed,
            'errors' => $errors,
            'per_partition' => array_map(\count(...), $batches),
        ];
    }

    public function close(): void
    {
        foreach (array_keys($this->partitions) as $index) {
            $this->connection->deletePublisher($index);
        }
        $this->connection->close();
    }
}
