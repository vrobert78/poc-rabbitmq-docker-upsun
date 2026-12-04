<?php

namespace App\Stream;

/**
 * Super stream hash routing, compatible with the official stream clients (Java, Go, .NET, Python):
 * MurmurHash3 x86 32-bit of the routing key with seed 104729, modulo the partition count.
 * PHP's murmur3a is that exact hash, so a key lands on the same partition whatever the client.
 */
final class HashRouting
{
    public const SEED = 104729;

    public static function hash(string $routingKey): int
    {
        return (int) hexdec(hash('murmur3a', $routingKey, false, ['seed' => self::SEED]));
    }

    public static function partitionIndex(string $routingKey, int $partitionCount): int
    {
        return self::hash($routingKey) % $partitionCount;
    }
}
