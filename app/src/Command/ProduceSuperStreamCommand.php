<?php

namespace App\Command;

use App\RabbitMq\RabbitMqConnector;
use App\Stream\StreamException;
use App\SuperStream\DemoMessageFactory;
use App\SuperStream\SuperStreamProducer;
use Symfony\Component\Console\Attribute\Argument;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Attribute\Option;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Style\SymfonyStyle;

#[AsCommand(name: 'app:super-stream:produce', description: 'Publish demo messages to a super stream (created if missing) over the stream protocol')]
final class ProduceSuperStreamCommand
{
    /**
     * Retention for demo streams: 100 MB per partition, in 10 MB segments.
     * Retention removes whole segments, so with the 500 MB default segment size a 100 MB limit would never apply.
     */
    private const STREAM_ARGUMENTS = ['max-length-bytes' => '100000000', 'stream-max-segment-size-bytes' => '10000000'];

    public function __construct(private readonly RabbitMqConnector $rabbitMq)
    {
    }

    public function __invoke(
        SymfonyStyle $io,
        #[Argument('Super stream name')] string $name = 'orders',
        #[Option('Messages to publish')] int $count = 100,
        #[Option('Distinct routing keys')] int $keys = 10,
        #[Option('Partitions, when the super stream has to be created')] int $partitions = 3,
        #[Option('Seconds between batches of 10 messages, to watch consumers live')] float $interval = 0.0,
    ): int {
        if ($partitions < 1 || $partitions > 32) {
            $io->error(\sprintf('--partitions must be between 1 and 32, got %d', $partitions));

            return Command::INVALID;
        }
        if ($keys < 1) {
            $io->error(\sprintf('--keys must be at least 1, got %d', $keys));

            return Command::INVALID;
        }

        $connection = $this->rabbitMq->stream('produce-command');
        try {
            $streams = $connection->partitions($name);
        } catch (StreamException) {
            $streams = array_map(static fn (int $i) => $name.'-'.$i, range(0, $partitions - 1));
            $connection->createSuperStream($name, $streams, array_map('strval', array_keys($streams)), self::STREAM_ARGUMENTS);
            $io->note(\sprintf('Created super stream "%s" with partitions %s', $name, implode(', ', $streams)));
        }

        $producer = new SuperStreamProducer($connection, $streams);
        $factory = new DemoMessageFactory('produce-'.date('His'), $keys);
        $batch = $interval > 0 ? 10 : $count;
        for ($sent = 0; $sent < $count; $sent += $batch) {
            $result = $producer->send($factory->next(min($batch, $count - $sent), 'stream'));
            $io->writeln(\sprintf('sent %d, confirmed %d, errors %d (this batch per partition: %s)', $result['sent'], $result['confirmed'], $result['errors'], json_encode($result['per_partition'])));
            if ($interval > 0) {
                usleep((int) ($interval * 1_000_000));
            }
        }
        $producer->close();

        return Command::SUCCESS;
    }
}
