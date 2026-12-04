<?php

namespace App\Stream;

use App\Stream\Protocol\Wire;

/**
 * Where a subscription starts reading a stream.
 */
final readonly class OffsetSpec
{
    private const NONE = 0;
    private const FIRST = 1;
    private const LAST = 2;
    private const NEXT = 3;
    private const OFFSET = 4;

    private function __construct(public int $type, public ?int $offset = null)
    {
    }

    /** Only valid in a consumer update response for a consumer that is becoming inactive. */
    public static function none(): self
    {
        return new self(self::NONE);
    }

    public static function first(): self
    {
        return new self(self::FIRST);
    }

    public static function last(): self
    {
        return new self(self::LAST);
    }

    public static function next(): self
    {
        return new self(self::NEXT);
    }

    public static function offset(int $offset): self
    {
        return new self(self::OFFSET, $offset);
    }

    public function encode(): string
    {
        return Wire::u16($this->type).(self::OFFSET === $this->type ? Wire::u64((int) $this->offset) : '');
    }

    /** Lowest offset a consumer should hand to the application (chunks can start before it). */
    public function minimumOffset(): int
    {
        return self::OFFSET === $this->type ? (int) $this->offset : 0;
    }

    public function __toString(): string
    {
        return match ($this->type) {
            self::NONE => 'none',
            self::FIRST => 'first',
            self::LAST => 'last',
            self::NEXT => 'next',
            default => 'offset '.$this->offset,
        };
    }
}
