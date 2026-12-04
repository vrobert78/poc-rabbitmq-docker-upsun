<?php

namespace App\Tests\Unit;

use App\Stream\Amqp10\MessageCodec;
use App\SuperStream\DemoMessage;
use PHPUnit\Framework\TestCase;

final class MessageCodecTest extends TestCase
{
    public function testRoundTripKeepsBodyPropertiesAndApplicationProperties(): void
    {
        $encoded = MessageCodec::encode('{"hello":"world"}', ['key' => 'customer-001', 'seq' => 42, 'flag' => true], 'msg-1', 'application/json');

        $decoded = MessageCodec::decode($encoded);

        self::assertSame('{"hello":"world"}', $decoded['body']);
        self::assertSame(['message-id' => 'msg-1', 'content-type' => 'application/json'], $decoded['properties']);
        self::assertSame(['key' => 'customer-001', 'seq' => 42, 'flag' => true], $decoded['application_properties']);
    }

    public function testBodyOnlyMessageIsASingleDataSection(): void
    {
        // described type 0x00, smallulong 0x53 0x75 (data), vbin32 0xb0 with a 4-byte length
        self::assertSame("\x00\x53\x75\xb0\x00\x00\x00\x02hi", MessageCodec::encode('hi'));
    }

    public function testDecodesCompactEncodingsOtherClientsUse(): void
    {
        // message-annotations (map8 with a sym8 key and a str8 value) followed by amqp-value (str8)
        $annotations = "\x00\x53\x72\xc1\x0c\x02\xa3\x03x-a\xa1\x04bcde";
        $value = "\x00\x53\x77\xa1\x05hello";

        $decoded = MessageCodec::decode($annotations.$value);

        self::assertSame(['x-a' => 'bcde'], $decoded['message_annotations']);
        self::assertSame('hello', $decoded['body']);
    }

    public function testDemoMessageSurvivesTheStreamEncoding(): void
    {
        $message = new DemoMessage('customer-007', 3, 'stream', 'run-1');

        self::assertEquals($message, DemoMessage::fromAmqp10($message->toAmqp10()));
        self::assertSame('customer-007#3', $message->id());
    }
}
