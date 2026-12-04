<?php

namespace App\RabbitMq;

use App\Stream\StreamConnection;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use Symfony\Contracts\HttpClient\HttpClientInterface;

/**
 * Opens connections to the broker over its three interfaces: AMQP 0.9.1, stream protocol, management HTTP API.
 */
final readonly class RabbitMqConnector
{
    public function __construct(
        public RabbitMqSettings $settings,
        private HttpClientInterface $httpClient,
    ) {
    }

    public function amqp(): AMQPStreamConnection
    {
        $s = $this->settings;

        return new AMQPStreamConnection($s->host, $s->amqpPort, $s->user, $s->password, $s->vhost, connection_timeout: 5.0, read_write_timeout: 10.0);
    }

    public function stream(string $connectionName = 'symfony-super-stream-poc'): StreamConnection
    {
        $s = $this->settings;

        return StreamConnection::connect($s->host, $s->streamPort, $s->user, $s->password, $s->vhost, $connectionName);
    }

    /** @return array<mixed> decoded JSON of a management API GET, e.g. management('/overview') */
    public function management(string $path): array
    {
        return $this->httpClient->request('GET', $this->settings->managementUrl.'/api'.$path, [
            'auth_basic' => [$this->settings->user, $this->settings->password],
            'timeout' => 5,
        ])->toArray();
    }

    /**
     * The plugins enabled on the broker node, as the management API lists them.
     *
     * Right after the broker starts, the API lists the node without its statistics,
     * enabled_plugins among them, until it first collects them: within
     * collect_statistics_interval, 5 seconds by default. This waits for them.
     *
     * @return list<string>
     */
    public function enabledPlugins(float $timeout = 10.0): array
    {
        $deadline = microtime(true) + $timeout;
        while (null === ($plugins = $this->management('/nodes')[0]['enabled_plugins'] ?? null)) {
            if (microtime(true) >= $deadline) {
                throw new \RuntimeException(\sprintf('the management API still lists the node without its statistics, enabled_plugins among them, after %.0f s', $timeout));
            }
            usleep(500_000);
        }

        return $plugins;
    }
}
