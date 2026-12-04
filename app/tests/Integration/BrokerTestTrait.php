<?php

namespace App\Tests\Integration;

use App\RabbitMq\RabbitMqSettings;

/**
 * Integration tests need the broker: run them where it is reachable,
 * e.g. `docker compose exec app php bin/phpunit` or over SSH on Upsun.
 */
trait BrokerTestTrait
{
    private static function skipWithoutBroker(RabbitMqSettings $settings): void
    {
        $socket = '' === $settings->password ? false : @stream_socket_client(\sprintf('tcp://%s:%d', $settings->host, $settings->streamPort), $errno, $error, 1.0);
        if (false === $socket) {
            self::markTestSkipped(\sprintf('No broker at %s:%d with credentials (run inside docker compose)', $settings->host, $settings->streamPort));
        }
        fclose($socket);
    }
}
