<?php

namespace App\Tests\Unit;

use App\Controller\StatusAccess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\HttpFoundation\Request;

final class StatusAccessTest extends TestCase
{
    /**
     * @return iterable<string, array{string, string, ?string, bool}>
     */
    public static function cases(): iterable
    {
        yield 'no token, prod: closed' => ['', 'prod', null, false];
        yield 'no token, prod, any header: closed' => ['', 'prod', 'Bearer ', false];
        yield 'no token, dev: open' => ['', 'dev', null, true];
        yield 'no token, test: open' => ['', 'test', null, true];
        yield 'token, prod, no header' => ['s3cret', 'prod', null, false];
        yield 'token, prod, wrong token' => ['s3cret', 'prod', 'Bearer nope', false];
        yield 'token, prod, not a bearer header' => ['s3cret', 'prod', 's3cret', false];
        yield 'token, prod, right token' => ['s3cret', 'prod', 'Bearer s3cret', true];
        yield 'token, dev, no header: the token applies everywhere' => ['s3cret', 'dev', null, false];
    }

    #[DataProvider('cases')]
    public function testAccess(string $token, string $environment, ?string $authorization, bool $allowed): void
    {
        $request = Request::create('/verify');
        if (null !== $authorization) {
            $request->headers->set('Authorization', $authorization);
        }

        self::assertSame($allowed, (new StatusAccess($token, $environment))->allows($request));
    }
}
