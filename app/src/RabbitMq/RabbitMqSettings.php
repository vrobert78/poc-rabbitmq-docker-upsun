<?php

namespace App\RabbitMq;

use Symfony\Component\DependencyInjection\Attribute\Autowire;

/**
 * Where the broker is and how to log in.
 *
 * On Upsun the host comes from the relationship to the `rabbitmq` docker app
 * (PLATFORM_RELATIONSHIPS); the relationship points at the app's `http` endpoint,
 * which serves the management API. AMQP (5672) and streams (5552) are reached on
 * the same host. Locally (compose) everything comes from the RMQ_* env vars.
 */
final class RabbitMqSettings
{
    public readonly string $host;
    public readonly string $managementUrl;
    public readonly string $password;
    /** Which configuration source was used, for diagnostics. */
    public readonly string $source;

    public function __construct(
        #[Autowire(env: 'RMQ_HOST')] string $host,
        #[Autowire(env: 'int:RMQ_AMQP_PORT')] public readonly int $amqpPort,
        #[Autowire(env: 'int:RMQ_STREAM_PORT')] public readonly int $streamPort,
        #[Autowire(env: 'RMQ_MANAGEMENT_URL')] string $managementUrl,
        #[Autowire(env: 'RMQ_USER')] public readonly string $user,
        #[Autowire(env: 'RMQ_PASSWORD')] string $password,
        #[Autowire(env: 'RMQ_VHOST')] public readonly string $vhost,
        #[Autowire(env: 'RMQ_RELATIONSHIP')] string $relationship,
        #[Autowire(env: 'default::PLATFORM_RELATIONSHIPS')] ?string $platformRelationships = null,
        #[Autowire(env: 'default::PLATFORM_PROJECT_ENTROPY')] ?string $projectEntropy = null,
    ) {
        $endpoint = self::relationshipEndpoint($platformRelationships, $relationship);
        if (null !== $endpoint) {
            $this->host = $endpoint['host'];
            $this->managementUrl = \sprintf('%s://%s:%d', $endpoint['scheme'] ?? 'http', $endpoint['host'], $endpoint['port']);
            $this->source = \sprintf('PLATFORM_RELATIONSHIPS[%s]', $relationship);
        } else {
            $this->host = $host;
            $this->managementUrl = rtrim($managementUrl, '/');
            $this->source = 'RMQ_HOST / RMQ_MANAGEMENT_URL';
        }

        // Same derivation as rabbitmq/start.sh.
        $this->password = match (true) {
            '' !== $password => $password,
            null !== $projectEntropy && '' !== $projectEntropy => substr(hash('sha256', $projectEntropy.'rabbitmq'), 0, 32),
            default => '',
        };
    }

    /** @return array{host: string, port: int, scheme?: string}|null */
    private static function relationshipEndpoint(?string $platformRelationships, string $relationship): ?array
    {
        if (null === $platformRelationships || '' === $platformRelationships) {
            return null;
        }
        $relationships = json_decode((string) base64_decode($platformRelationships, true), true);

        return $relationships[$relationship][0] ?? null;
    }
}
