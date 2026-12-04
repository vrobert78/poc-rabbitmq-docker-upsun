<?php

namespace App\Tests\Unit;

use App\Stream\HashRouting;
use PHPUnit\Framework\TestCase;

final class HashRoutingTest extends TestCase
{
    public function testPhpMurmur3aIsTheReferenceMurmurHash3X86With32Bits(): void
    {
        // Reference vectors of MurmurHash3_x86_32 (smhasher); the official stream clients use this hash.
        self::assertSame('248bfa47', hash('murmur3a', 'hello'));
        self::assertSame('00000000', hash('murmur3a', ''));
        self::assertSame('514e28b7', hash('murmur3a', '', false, ['seed' => 1]));
    }

    public function testRoutingIsDeterministicAndCoversEveryPartition(): void
    {
        $hits = [0, 0, 0];
        for ($i = 0; $i < 300; ++$i) {
            $key = \sprintf('customer-%03d', $i);
            $partition = HashRouting::partitionIndex($key, 3);
            self::assertSame($partition, HashRouting::partitionIndex($key, 3));
            ++$hits[$partition];
        }

        self::assertNotContains(0, $hits);
    }

    public function testUsesTheStreamClientsSeed(): void
    {
        self::assertSame(104729, HashRouting::SEED);
        self::assertSame(hexdec(hash('murmur3a', 'order-1', false, ['seed' => 104729])), HashRouting::hash('order-1'));
    }
}
