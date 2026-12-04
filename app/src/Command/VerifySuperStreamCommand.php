<?php

namespace App\Command;

use App\Verification\CheckResult;
use App\Verification\Status;
use App\Verification\SuperStreamVerifier;
use App\Verification\VerifyOptions;
use Symfony\Component\Console\Attribute\AsCommand;
use Symfony\Component\Console\Attribute\Option;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Style\SymfonyStyle;

#[AsCommand(
    name: 'app:super-stream:verify',
    description: 'End-to-end check of RabbitMQ super streams: connectivity, topology, publish/consume over the stream protocol and AMQP 0.9.1, offset tracking, single active consumer',
)]
final class VerifySuperStreamCommand
{
    public function __construct(private readonly SuperStreamVerifier $verifier)
    {
    }

    public function __invoke(
        SymfonyStyle $io,
        #[Option('Super stream to create (deleted afterwards unless --keep)')] ?string $name = null,
        #[Option('Number of partitions')] int $partitions = 3,
        #[Option('Messages published over the stream protocol')] int $streamMessages = 300,
        #[Option('Messages published over AMQP 0.9.1')] int $amqpMessages = 60,
        #[Option('Distinct routing keys')] int $keys = 20,
        #[Option('Keep the super stream after the run')] bool $keep = false,
        #[Option('Only check connectivity (ports, management API, stream handshake)')] bool $probe = false,
    ): int {
        $io->title($probe ? 'RabbitMQ connectivity probe' : 'RabbitMQ super stream verification');

        $print = static function (CheckResult $r) use ($io): void {
            $color = match ($r->status) {
                Status::Pass => 'green',
                Status::Fail => 'red',
                Status::Warn => 'yellow',
                default => 'gray',
            };
            $io->writeln(\sprintf('<fg=%s;options=bold>%s</> %-26s %s <fg=gray>(%.0f ms)</>', $color, $r->status->value, $r->name, $r->detail, $r->durationMs));
        };

        $results = $probe
            ? $this->verifier->probe($print)
            : $this->verifier->verify(new VerifyOptions(
                superStream: $name ?? 'poc-verify-'.date('His'),
                partitions: $partitions,
                streamMessages: $streamMessages,
                amqpMessages: $amqpMessages,
                keys: $keys,
                keep: $keep,
            ), $print);

        $io->newLine();
        $counts = array_count_values(array_map(static fn (CheckResult $r) => $r->status->value, $results));
        $summary = implode(', ', array_map(static fn (string $s, int $c) => "$c $s", array_keys($counts), $counts));
        if (SuperStreamVerifier::hasFailures($results)) {
            $io->error($summary);

            return Command::FAILURE;
        }
        $io->success($summary);

        return Command::SUCCESS;
    }
}
