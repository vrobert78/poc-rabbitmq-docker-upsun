<?php

namespace App\Tests\Unit;

use App\RabbitMq\RabbitMqSettings;
use PHPUnit\Framework\TestCase;

final class RabbitMqSettingsTest extends TestCase
{
    public function testLocalSettingsComeFromEnvironmentVariables(): void
    {
        $settings = $this->settings(password: 'secret');

        self::assertSame('rabbitmq', $settings->host);
        self::assertSame('http://rabbitmq:15672', $settings->managementUrl);
        self::assertSame('secret', $settings->password);
    }

    public function testOnUpsunTheRelationshipGivesHostAndManagementUrl(): void
    {
        $relationships = base64_encode(json_encode(['rabbitmq' => [[
            'host' => 'rabbitmq.internal', 'port' => 80, 'scheme' => 'http', 'service' => 'rabbitmq',
        ]]]));

        $settings = $this->settings(password: 'secret', relationships: $relationships);

        self::assertSame('rabbitmq.internal', $settings->host);
        self::assertSame('http://rabbitmq.internal:80', $settings->managementUrl);
        self::assertSame('PLATFORM_RELATIONSHIPS[rabbitmq]', $settings->source);
    }

    public function testDerivedPasswordMatchesTheRabbitmqStartScript(): void
    {
        $entropy = 'S0meProjectEntropy';
        $settings = $this->settings(password: '', entropy: $entropy);

        self::assertSame(32, \strlen($settings->password));
        if (null === shell_exec('command -v sha256sum')) {
            self::markTestIncomplete('sha256sum not available to compare with the shell derivation');
        }
        // Same pipeline as rabbitmq/start.sh. Under compose, the integration tests also
        // check the real script: both containers derive the password from the same entropy.
        $shell = trim((string) shell_exec(\sprintf('printf "%%s" %s | sha256sum | cut -c1-32', escapeshellarg($entropy.'rabbitmq'))));
        self::assertSame($shell, $settings->password);
    }

    private function settings(string $password, ?string $relationships = null, ?string $entropy = null): RabbitMqSettings
    {
        return new RabbitMqSettings('rabbitmq', 5672, 5552, 'http://rabbitmq:15672/', 'poc', $password, '/', 'rabbitmq', $relationships, $entropy);
    }
}
