<?php

namespace App\Verification;

final readonly class CheckResult implements \JsonSerializable
{
    public function __construct(
        public string $name,
        public Status $status,
        public string $detail,
        public float $durationMs,
    ) {
    }

    public function jsonSerialize(): array
    {
        return [
            'check' => $this->name,
            'status' => $this->status->value,
            'detail' => $this->detail,
            'duration_ms' => round($this->durationMs, 1),
        ];
    }
}
