<?php

namespace App\Tests\Integration;

use App\RabbitMq\RabbitMqSettings;
use Symfony\Bundle\FrameworkBundle\Test\WebTestCase;

final class StatusControllerTest extends WebTestCase
{
    use BrokerTestTrait;

    public function testProbeReportsAReachableBrokerWithStreamsEnabled(): void
    {
        $client = self::createClient();
        self::skipWithoutBroker(self::getContainer()->get(RabbitMqSettings::class));

        $client->request('GET', '/');

        self::assertResponseIsSuccessful();
        $report = json_decode((string) $client->getResponse()->getContent(), true);
        self::assertTrue($report['ok']);
        $statuses = array_column($report['checks'], 'status', 'check');
        self::assertSame('PASS', $statuses['tcp.stream']);
        self::assertSame('PASS', $statuses['management.plugins']);
        self::assertSame('PASS', $statuses['stream.handshake']);
    }

    public function testVerifyEndpointRunsTheSuperStreamChecks(): void
    {
        $client = self::createClient();
        self::skipWithoutBroker(self::getContainer()->get(RabbitMqSettings::class));

        $client->request('GET', '/verify');

        self::assertResponseIsSuccessful();
        $report = json_decode((string) $client->getResponse()->getContent(), true);
        self::assertTrue($report['ok'], json_encode($report, \JSON_PRETTY_PRINT));
        self::assertContains('sac.failover', array_column($report['checks'], 'check'));
    }
}
