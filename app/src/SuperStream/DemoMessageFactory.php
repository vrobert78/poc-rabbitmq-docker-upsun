<?php

namespace App\SuperStream;

/**
 * Generates messages round-robin over a fixed set of keys, numbering each key's messages 1, 2, 3...
 */
final class DemoMessageFactory
{
    private int $cursor = 0;
    /** @var array<string, int> */
    private array $lastSeq = [];

    public function __construct(private readonly string $run, private readonly int $keys)
    {
    }

    /** @return list<DemoMessage> */
    public function next(int $count, string $via): array
    {
        $messages = [];
        for ($i = 0; $i < $count; ++$i) {
            $key = \sprintf('customer-%03d', $this->cursor++ % $this->keys);
            $this->lastSeq[$key] = ($this->lastSeq[$key] ?? 0) + 1;
            $messages[] = new DemoMessage($key, $this->lastSeq[$key], $via, $this->run);
        }

        return $messages;
    }
}
