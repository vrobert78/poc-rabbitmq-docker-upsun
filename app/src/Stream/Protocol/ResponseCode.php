<?php

namespace App\Stream\Protocol;

final class ResponseCode
{
    public const OK = 0x01;
    public const STREAM_DOES_NOT_EXIST = 0x02;
    public const STREAM_ALREADY_EXISTS = 0x05;
    public const NO_OFFSET = 0x13;

    private const NAMES = [
        0x01 => 'OK',
        0x02 => 'stream does not exist',
        0x03 => 'subscription id already exists',
        0x04 => 'subscription id does not exist',
        0x05 => 'stream already exists',
        0x06 => 'stream not available',
        0x07 => 'SASL mechanism not supported',
        0x08 => 'authentication failure',
        0x09 => 'SASL error',
        0x0A => 'SASL challenge',
        0x0B => 'SASL authentication failure loopback',
        0x0C => 'virtual host access failure',
        0x0D => 'unknown frame',
        0x0E => 'frame too large',
        0x0F => 'internal error',
        0x10 => 'access refused',
        0x11 => 'precondition failed',
        0x12 => 'publisher does not exist',
        0x13 => 'no offset',
    ];

    public static function describe(int $code): string
    {
        return \sprintf('%s (0x%02x)', self::NAMES[$code] ?? 'unknown', $code);
    }
}
