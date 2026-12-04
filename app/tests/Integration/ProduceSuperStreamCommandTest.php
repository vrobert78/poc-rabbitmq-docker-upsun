<?php

namespace App\Tests\Integration;

use PHPUnit\Framework\Attributes\DataProvider;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Bundle\FrameworkBundle\Test\KernelTestCase;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class ProduceSuperStreamCommandTest extends KernelTestCase
{
    /**
     * @return iterable<string, array{array<string, int>, string}>
     */
    public static function invalidOptions(): iterable
    {
        yield 'no partitions' => [['--partitions' => 0], '--partitions must be between 1 and 32, got 0'];
        yield 'negative partitions' => [['--partitions' => -2], '--partitions must be between 1 and 32, got -2'];
        yield 'too many partitions' => [['--partitions' => 33], '--partitions must be between 1 and 32, got 33'];
        yield 'no keys' => [['--keys' => 0], '--keys must be at least 1, got 0'];
    }

    /**
     * The options are checked before any connection to the broker, so this test needs none.
     *
     * @param array<string, int> $options
     */
    #[DataProvider('invalidOptions')]
    public function testInvalidOptionsStopBeforeTouchingTheBroker(array $options, string $message): void
    {
        self::bootKernel();
        $tester = new CommandTester((new Application(self::$kernel))->find('app:super-stream:produce'));

        $exitCode = $tester->execute(['name' => 'poc-test-invalid-options'] + $options);

        self::assertSame(Command::INVALID, $exitCode);
        self::assertStringContainsString($message, preg_replace('/\s+/', ' ', $tester->getDisplay()));
    }
}
