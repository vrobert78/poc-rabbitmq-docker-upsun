<?php

namespace App\Controller;

use Symfony\Component\DependencyInjection\Attribute\Autowire;
use Symfony\Component\HttpFoundation\Request;

/**
 * Who may call the status endpoints. They create and delete streams on the broker,
 * so on a public route they need a token:
 * - POC_VERIFY_TOKEN set: requests must send "Authorization: Bearer <token>", in every environment.
 * - POC_VERIFY_TOKEN empty: open in dev and test (local runs), closed in prod.
 */
final class StatusAccess
{
    public function __construct(
        #[Autowire(env: 'POC_VERIFY_TOKEN')] private readonly string $token,
        #[Autowire(param: 'kernel.environment')] private readonly string $environment,
    ) {
    }

    public function allows(Request $request): bool
    {
        if ('' === $this->token) {
            return 'prod' !== $this->environment;
        }

        $authorization = (string) $request->headers->get('Authorization', '');

        return str_starts_with($authorization, 'Bearer ') && hash_equals($this->token, substr($authorization, 7));
    }
}
