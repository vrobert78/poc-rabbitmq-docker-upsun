<?php

namespace App\Stream\Amqp10;

use App\Stream\Protocol\ByteReader;
use App\Stream\StreamException;

/**
 * Minimal AMQP 1.0 message codec.
 *
 * Streams store messages in the AMQP 1.0 format: a message published over the
 * stream protocol must be AMQP 1.0 encoded so that AMQP 0.9.1 / 1.0 consumers can
 * read it, and messages published over AMQP 0.9.1 come back AMQP 1.0 encoded to
 * stream protocol consumers. This codec covers what the POC needs: it encodes
 * properties + application-properties + data sections, and decodes any message.
 */
final class MessageCodec
{
    private const SECTION_HEADER = 0x70;
    private const SECTION_DELIVERY_ANNOTATIONS = 0x71;
    private const SECTION_MESSAGE_ANNOTATIONS = 0x72;
    private const SECTION_PROPERTIES = 0x73;
    private const SECTION_APPLICATION_PROPERTIES = 0x74;
    private const SECTION_DATA = 0x75;
    private const SECTION_AMQP_SEQUENCE = 0x76;
    private const SECTION_AMQP_VALUE = 0x77;
    private const SECTION_FOOTER = 0x78;

    private const PROPERTY_FIELDS = [
        'message-id', 'user-id', 'to', 'subject', 'reply-to', 'correlation-id', 'content-type',
        'content-encoding', 'absolute-expiry-time', 'creation-time', 'group-id', 'group-sequence', 'reply-to-group-id',
    ];

    /**
     * @param array<string, string|int|bool> $applicationProperties
     */
    public static function encode(string $body, array $applicationProperties = [], ?string $messageId = null, ?string $contentType = null): string
    {
        $encoded = '';

        if (null !== $messageId || null !== $contentType) {
            // properties: message-id (0), content-type (6); fields in between are null
            $fields = [self::str($messageId), "\x40", "\x40", "\x40", "\x40", "\x40", self::sym($contentType)];
            $encoded .= self::described(self::SECTION_PROPERTIES, self::list32($fields));
        }

        if ([] !== $applicationProperties) {
            $items = [];
            foreach ($applicationProperties as $key => $value) {
                $items[] = self::str((string) $key);
                $items[] = match (true) {
                    \is_int($value) => "\x81".pack('J', $value),
                    \is_bool($value) => $value ? "\x41" : "\x42",
                    default => self::str((string) $value),
                };
            }
            $payload = pack('N', \count($items)).implode('', $items);
            $encoded .= self::described(self::SECTION_APPLICATION_PROPERTIES, "\xd1".pack('N', \strlen($payload)).$payload);
        }

        return $encoded.self::described(self::SECTION_DATA, "\xb0".pack('N', \strlen($body)).$body);
    }

    /**
     * @return array{body: string, properties: array<string, mixed>, application_properties: array<string, mixed>, message_annotations: array<string, mixed>}
     */
    public static function decode(string $bytes): array
    {
        $message = ['body' => '', 'properties' => [], 'application_properties' => [], 'message_annotations' => []];
        $reader = new ByteReader($bytes);

        while ($reader->remaining() > 0) {
            if (0x00 !== $reader->u8()) {
                throw new StreamException('Not an AMQP 1.0 message: expected a described section');
            }
            $descriptor = self::readValue($reader);
            $value = self::readValue($reader);

            switch ($descriptor) {
                case self::SECTION_PROPERTIES:
                    foreach ((array) $value as $index => $field) {
                        if (null !== $field && isset(self::PROPERTY_FIELDS[$index])) {
                            $message['properties'][self::PROPERTY_FIELDS[$index]] = $field;
                        }
                    }
                    break;
                case self::SECTION_APPLICATION_PROPERTIES:
                    $message['application_properties'] = (array) $value;
                    break;
                case self::SECTION_MESSAGE_ANNOTATIONS:
                    $message['message_annotations'] = (array) $value;
                    break;
                case self::SECTION_DATA:
                    $message['body'] .= (string) $value;
                    break;
                case self::SECTION_AMQP_VALUE:
                case self::SECTION_AMQP_SEQUENCE:
                    $message['body'] .= \is_string($value) ? $value : json_encode($value, \JSON_THROW_ON_ERROR);
                    break;
                case self::SECTION_HEADER:
                case self::SECTION_DELIVERY_ANNOTATIONS:
                case self::SECTION_FOOTER:
                    break;
                default:
                    throw new StreamException('Unknown AMQP 1.0 section descriptor '.var_export($descriptor, true));
            }
        }

        return $message;
    }

    private static function described(int $descriptor, string $value): string
    {
        return "\x00\x53".\chr($descriptor).$value;
    }

    private static function str(?string $value): string
    {
        return null === $value ? "\x40" : "\xb1".pack('N', \strlen($value)).$value;
    }

    private static function sym(?string $value): string
    {
        return null === $value ? "\x40" : "\xb3".pack('N', \strlen($value)).$value;
    }

    /** @param list<string> $encodedItems */
    private static function list32(array $encodedItems): string
    {
        $payload = pack('N', \count($encodedItems)).implode('', $encodedItems);

        return "\xd0".pack('N', \strlen($payload)).$payload;
    }

    private static function readValue(ByteReader $reader, ?int $constructor = null): mixed
    {
        $code = $constructor ?? $reader->u8();

        return match ($code) {
            0x00 => self::readDescribed($reader),
            0x40 => null,
            0x41 => true,
            0x42 => false,
            0x56 => 0x01 === $reader->u8(),
            0x43, 0x44 => 0,
            0x45 => [],
            0x50, 0x52, 0x53 => $reader->u8(),
            0x51, 0x54, 0x55 => $reader->i8(),
            0x60 => $reader->u16(),
            0x61 => $reader->i16(),
            0x70, 0x73 => $reader->u32(),
            0x71 => $reader->i32(),
            0x72 => $reader->float(),
            0x74 => $reader->raw(4),
            0x80 => $reader->u64(),
            0x81, 0x83 => $reader->i64(),
            0x82 => $reader->double(),
            0x84 => $reader->raw(8),
            0x94 => $reader->raw(16),
            0x98 => vsprintf('%s%s-%s-%s-%s-%s%s%s', str_split(bin2hex($reader->raw(16)), 4)),
            0xA0, 0xA1, 0xA3 => $reader->raw($reader->u8()),
            0xB0, 0xB1, 0xB3 => $reader->raw($reader->u32()),
            0xC0 => self::readList($reader, self::compoundCount($reader, false)),
            0xD0 => self::readList($reader, self::compoundCount($reader, true)),
            0xC1 => self::readMap($reader, self::compoundCount($reader, false)),
            0xD1 => self::readMap($reader, self::compoundCount($reader, true)),
            0xE0 => self::readArray($reader, self::compoundCount($reader, false)),
            0xF0 => self::readArray($reader, self::compoundCount($reader, true)),
            default => throw new StreamException(\sprintf('Unsupported AMQP 1.0 type constructor 0x%02x', $code)),
        };
    }

    /** Compound types start with their size in bytes (not needed here) and their element count. */
    private static function compoundCount(ByteReader $reader, bool $wide): int
    {
        $wide ? $reader->u32() : $reader->u8();

        return $wide ? $reader->u32() : $reader->u8();
    }

    private static function readDescribed(ByteReader $reader): mixed
    {
        self::readValue($reader); // descriptor, not needed for the values the POC reads

        return self::readValue($reader);
    }

    /** @return list<mixed> */
    private static function readList(ByteReader $reader, int $count): array
    {
        $items = [];
        for ($i = 0; $i < $count; ++$i) {
            $items[] = self::readValue($reader);
        }

        return $items;
    }

    /** @return array<string, mixed> */
    private static function readMap(ByteReader $reader, int $count): array
    {
        $map = [];
        for ($i = 0; $i < $count; $i += 2) {
            $key = self::readValue($reader);
            $map[\is_scalar($key) ? (string) $key : json_encode($key)] = self::readValue($reader);
        }

        return $map;
    }

    /** @return list<mixed> */
    private static function readArray(ByteReader $reader, int $count): array
    {
        $constructor = $reader->u8();
        $items = [];
        for ($i = 0; $i < $count; ++$i) {
            $items[] = self::readValue($reader, $constructor);
        }

        return $items;
    }
}
