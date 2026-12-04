<?php

namespace App\Stream\Protocol;

/**
 * Stream protocol command keys. Responses carry the same key with the 0x8000 bit set.
 */
final class Command
{
    public const DECLARE_PUBLISHER = 0x0001;
    public const PUBLISH = 0x0002;
    public const PUBLISH_CONFIRM = 0x0003;
    public const PUBLISH_ERROR = 0x0004;
    public const DELETE_PUBLISHER = 0x0006;
    public const SUBSCRIBE = 0x0007;
    public const DELIVER = 0x0008;
    public const CREDIT = 0x0009;
    public const STORE_OFFSET = 0x000A;
    public const QUERY_OFFSET = 0x000B;
    public const UNSUBSCRIBE = 0x000C;
    public const CREATE = 0x000D;
    public const DELETE = 0x000E;
    public const METADATA = 0x000F;
    public const METADATA_UPDATE = 0x0010;
    public const PEER_PROPERTIES = 0x0011;
    public const SASL_HANDSHAKE = 0x0012;
    public const SASL_AUTHENTICATE = 0x0013;
    public const TUNE = 0x0014;
    public const OPEN = 0x0015;
    public const CLOSE = 0x0016;
    public const HEARTBEAT = 0x0017;
    public const ROUTE = 0x0018;
    public const PARTITIONS = 0x0019;
    public const CONSUMER_UPDATE = 0x001A;
    public const STREAM_STATS = 0x001C;
    public const CREATE_SUPER_STREAM = 0x001D;
    public const DELETE_SUPER_STREAM = 0x001E;

    public const RESPONSE_FLAG = 0x8000;
    public const VERSION_1 = 1;
}
