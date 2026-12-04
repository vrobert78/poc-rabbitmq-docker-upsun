<?php

namespace App\Stream\Protocol;

use App\Stream\StreamException;

/**
 * Cursor over a binary buffer, big-endian as the RabbitMQ stream protocol and AMQP 1.0 are.
 */
final class ByteReader
{
    private int $position = 0;

    public function __construct(private readonly string $buffer)
    {
    }

    public function remaining(): int
    {
        return \strlen($this->buffer) - $this->position;
    }

    public function raw(int $length): string
    {
        if ($length < 0 || $length > $this->remaining()) {
            throw new StreamException(\sprintf('Truncated frame: wanted %d bytes, %d left', $length, $this->remaining()));
        }
        $bytes = substr($this->buffer, $this->position, $length);
        $this->position += $length;

        return $bytes;
    }

    public function skip(int $length): void
    {
        $this->raw($length);
    }

    public function u8(): int
    {
        return \ord($this->raw(1));
    }

    public function i8(): int
    {
        return unpack('c', $this->raw(1))[1];
    }

    public function u16(): int
    {
        return unpack('n', $this->raw(2))[1];
    }

    public function i16(): int
    {
        $value = $this->u16();

        return $value >= 0x8000 ? $value - 0x10000 : $value;
    }

    public function u32(): int
    {
        return unpack('N', $this->raw(4))[1];
    }

    public function i32(): int
    {
        $value = $this->u32();

        return $value >= 0x80000000 ? $value - 0x100000000 : $value;
    }

    /** Unsigned 64-bit; offsets and ids never reach 2^63 in practice. */
    public function u64(): int
    {
        return unpack('J', $this->raw(8))[1];
    }

    /** PHP integers are signed 64-bit, so the big-endian bit pattern already reads as two's complement. */
    public function i64(): int
    {
        return $this->u64();
    }

    public function float(): float
    {
        return unpack('G', $this->raw(4))[1];
    }

    public function double(): float
    {
        return unpack('E', $this->raw(8))[1];
    }

    /** Stream protocol string: int16 length (-1 = null) followed by UTF-8 bytes. */
    public function string(): ?string
    {
        $length = $this->i16();

        return -1 === $length ? null : $this->raw($length);
    }

    /** Stream protocol bytes: int32 length (-1 = null). */
    public function bytes(): ?string
    {
        $length = $this->i32();

        return -1 === $length ? null : $this->raw($length);
    }

    /** @return list<string> */
    public function stringArray(): array
    {
        $items = [];
        for ($i = 0, $count = $this->i32(); $i < $count; ++$i) {
            $items[] = (string) $this->string();
        }

        return $items;
    }

    /** @return array<string, string> */
    public function stringMap(): array
    {
        $map = [];
        for ($i = 0, $count = $this->i32(); $i < $count; ++$i) {
            $key = (string) $this->string();
            $map[$key] = (string) $this->string();
        }

        return $map;
    }
}
