<?php

namespace App\Command;

use App\RabbitMq\RabbitMqConnector;
use App\SuperStream\DemoMessage;
use App\SuperStream\SingleActiveConsumer;
use Symfony\Component\Console\Attribute\Argument;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Attribute\Option;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Style\SymfonyStyle;

#[AsCommand(
    name: 'app:super-stream:consume',
    description: 'Join a single-active-consumer group on a super stream; run it in two terminals to watch partitions rebalance and fail over',
)]
final class ConsumeSuperStreamCommand
{
    public function __construct(private readonly RabbitMqConnector $rabbitMq)
    {
    }

    public function __invoke(
        SymfonyStyle $io,
        #[Argument('Super stream name')] string $name = 'orders',
        #[Option('Consumer group name (offsets are stored under it)')] string $group = 'demo-group',
        #[Option('Seconds to run before leaving the group')] int $duration = 120,
        #[Option('Print every message instead of one line per 50')] bool $printAll = false,
    ): int {
        $member = gethostname().'#'.getmypid();
        $connection = $this->rabbitMq->stream('consume-command '.$member);
        $partitions = $connection->partitions($name);

        $consumer = new SingleActiveConsumer(
            $member,
            $connection,
            $name,
            $partitions,
            $group,
            onMessage: static function (SingleActiveConsumer $c, int $partition, int $offset, DemoMessage $m) use ($io, $partitions, $printAll): void {
                if ($printAll || 0 === \count($c->processed) % 50) {
                    $io->writeln(\sprintf('  %s offset %d: %s (total %d)', $partitions[$partition], $offset, $m->id(), \count($c->processed)));
                }
            },
            onUpdate: static function (SingleActiveConsumer $c, int $partition, bool $active, string $from) use ($io, $partitions): void {
                $io->writeln(\sprintf('<info>%s</info> %s %s (%s) — now active on [%s]',
                    date('H:i:s'), $active ? 'ACTIVE on' : 'released', $partitions[$partition], $from,
                    implode(', ', array_map(static fn (int $p) => $partitions[$p], $c->activePartitions()))));
            },
        );

        $io->writeln(\sprintf('Member %s joining group "%s" on %s (partitions %s) for %ds', $member, $group, $name, implode(', ', $partitions), $duration));
        $consumer->join();

        $deadline = time() + $duration;
        $lastStore = microtime(true);
        while (time() < $deadline) {
            $consumer->poll(0.5);
            if (microtime(true) - $lastStore > 5) {
                $consumer->storeOffsets();
                $lastStore = microtime(true);
            }
        }
        $consumer->leave();
        $io->success(\sprintf('Left the group after processing %d messages', \count($consumer->processed)));

        return Command::SUCCESS;
    }
}
