<?php

namespace App\Verification;

final readonly class VerifyOptions
{
    public function __construct(
        public string $superStream,
        public int $partitions = 3,
        public int $streamMessages = 300,
        public int $amqpMessages = 60,
        public int $waveMessages = 30,
        public int $keys = 20,
        public bool $keep = false,
        public float $timeout = 20.0,
    ) {
        if ($partitions < 2 || $partitions > 32) {
            throw new \InvalidArgumentException('partitions must be between 2 and 32 (single active consumer checks need at least 2)');
        }
    }
}
