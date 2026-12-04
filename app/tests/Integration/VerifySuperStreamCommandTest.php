<?php

namespace App\Tests\Integration;

use App\RabbitMq\RabbitMqSettings;
use Symfony\Bundle\FrameworkBundle\Console\Application;
use Symfony\Bundle\FrameworkBundle\Test\KernelTestCase;
use Symfony\Component\Console\Command\Command;
use Symfony\Component\Console\Tester\CommandTester;

final class VerifySuperStreamCommandTest extends KernelTestCase
{
    use BrokerTestTrait;

    public function testFullVerificationPassesAgainstTheBroker(): void
    {
        self::bootKernel();
        self::skipWithoutBroker(self::getContainer()->get(RabbitMqSettings::class));

        $tester = new CommandTester((new Application(self::$kernel))->find('app:super-stream:verify'));
        $exitCode = $tester->execute(['--stream-messages' => 90, '--amqp-messages' => 30, '--partitions' => 3]);

        $output = $tester->getDisplay();
        self::assertSame(Command::SUCCESS, $exitCode, $output);
        self::assertStringNotContainsString('FAIL', $output);
        foreach (['consume.stream', 'consume.amqp091', 'sac.rebalance', 'sac.failover', 'sac.delivery-guarantee'] as $check) {
            self::assertMatchesRegularExpression('/PASS\s+'.preg_quote($check, '/').'\s/', $output);
        }
    }
}
