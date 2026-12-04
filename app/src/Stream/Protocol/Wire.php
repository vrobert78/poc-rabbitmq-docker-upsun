<?php

namespace App\Stream\Protocol;

/**
 * Encoders for the RabbitMQ stream protocol primitive types.
 *
 * @see https://github.com/rabbitmq/rabbitmq-server/blob/main/deps/rabbitmq_stream/docs/PROTOCOL.adoc
 */
final class Wire
{
    public static function u8(int $value): string
    {
        return \chr($value & 0xFF);
    }

    public static function u16(int $value): string
    {
        return pack('n', $value & 0xFFFF);
    }

    public static function u32(int $value): string
    {
        return pack('N', $value & 0xFFFFFFFF);
    }

    public static function u64(int $value): string
    {
        return pack('J', $value);
    }

    public static function string(?string $value): string
    {
        return null === $value ? self::u16(-1) : self::u16(\strlen($value)).$value;
    }

    public static function bytes(?string $value): string
    {
        return null === $value ? self::u32(-1) : self::u32(\strlen($value)).$value;
    }

    /** @param list<string> $values */
    public static function stringArray(array $values): string
    {
        return self::u32(\count($values)).implode('', array_map(self::string(...), $values));
    }

    /** @param array<string, string> $map */
    public static function stringMap(array $map): string
    {
        $encoded = self::u32(\count($map));
        foreach ($map as $key => $value) {
            $encoded .= self::string((string) $key).self::string((string) $value);
        }

        return $encoded;
    }
}
