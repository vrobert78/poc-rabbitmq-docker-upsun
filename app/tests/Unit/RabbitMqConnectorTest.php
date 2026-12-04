<?php

namespace App\Tests\Unit;

use App\RabbitMq\RabbitMqConnector;
use App\RabbitMq\RabbitMqSettings;
use PHPUnit\Framework\TestCase;
use Symfony\Component\HttpClient\MockHttpClient;
use Symfony\Component\HttpClient\Response\MockResponse;

final class RabbitMqConnectorTest extends TestCase
{
    /** What GET /api/nodes returns right after the broker starts, before its first statistics collection. */
    private const NODE_WITHOUT_STATISTICS = [['name' => 'rabbit@localhost', 'type' => 'disc', 'running' => true, 'being_drained' => false]];
    private const PLUGINS = ['rabbitmq_management', 'rabbitmq_prometheus', 'rabbitmq_stream', 'rabbitmq_stream_management'];

    public function testEnabledPluginsWaitsForTheFirstNodeStatistics(): void
    {
        $http = new MockHttpClient([
            new MockResponse(json_encode(self::NODE_WITHOUT_STATISTICS)),
            new MockResponse(json_encode(self::NODE_WITHOUT_STATISTICS)),
            new MockResponse(json_encode([self::NODE_WITHOUT_STATISTICS[0] + ['enabled_plugins' => self::PLUGINS]])),
        ]);

        self::assertSame(self::PLUGINS, $this->connector($http)->enabledPlugins());
        self::assertSame(3, $http->getRequestsCount());
    }

    public function testEnabledPluginsDoesNotWaitWhenTheListIsThere(): void
    {
        $http = new MockHttpClient(new MockResponse(json_encode([['name' => 'rabbit@localhost', 'enabled_plugins' => ['rabbitmq_management']]])));

        self::assertSame(['rabbitmq_management'], $this->connector($http)->enabledPlugins());
        self::assertSame(1, $http->getRequestsCount());
    }

    public function testEnabledPluginsGivesUpAfterTheTimeout(): void
    {
        $http = new MockHttpClient(static fn () => new MockResponse(json_encode(self::NODE_WITHOUT_STATISTICS)));

        $this->expectExceptionMessage('the management API still lists the node without its statistics, enabled_plugins among them, after 1 s');
        try {
            $this->connector($http)->enabledPlugins(timeout: 1.0);
        } finally {
            self::assertGreaterThanOrEqual(2, $http->getRequestsCount());
        }
    }

    private function connector(MockHttpClient $http): RabbitMqConnector
    {
        return new RabbitMqConnector(new RabbitMqSettings('rabbitmq', 5672, 5552, 'http://rabbitmq:15672', 'poc', 'secret', '/', 'rabbitmq'), $http);
    }
}
