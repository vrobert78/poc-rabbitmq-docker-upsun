<?php

namespace App\Stream;

use App\Stream\Protocol\ByteReader;

/**
 * A command response: its response code and a reader positioned on the rest of the payload.
 */
final readonly class Response
{
    public function __construct(public int $code, public ByteReader $reader)
    {
    }
}
