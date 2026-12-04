<?php

namespace App\SuperStream;

use App\Stream\Amqp10\MessageCodec;

/**
 * Test message: a routing key (e.g. a customer id) and a per-key sequence number,
 * so consumers can check routing, per-key ordering, loss and duplicates.
 */
final readonly class DemoMessage
{
    public function __construct(
        public string $key,
        public int $seq,
        public string $via,
        public string $run,
    ) {
    }

    public function id(): string
    {
        return $this->key.'#'.$this->seq;
    }

    public function body(): string
    {
        return json_encode(['run' => $this->run, 'key' => $this->key, 'seq' => $this->seq, 'via' => $this->via], \JSON_THROW_ON_ERROR);
    }

    public static function fromBody(string $body): self
    {
        $data = json_decode($body, true, flags: \JSON_THROW_ON_ERROR);

        return new self((string) $data['key'], (int) $data['seq'], (string) $data['via'], (string) $data['run']);
    }

    /** AMQP 1.0 encoding used on the stream protocol, with the same metadata an AMQP 0.9.1 publisher sets. */
    public function toAmqp10(): string
    {
        return MessageCodec::encode($this->body(), ['key' => $this->key, 'seq' => $this->seq, 'via' => $this->via], $this->id(), 'application/json');
    }

    public static function fromAmqp10(string $message): self
    {
        return self::fromBody(MessageCodec::decode($message)['body']);
    }
}
