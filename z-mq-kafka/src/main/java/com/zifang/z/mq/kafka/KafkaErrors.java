package com.zifang.z.mq.kafka;

/**
 * Kafka 协议错误码（与 org.apache.kafka.common.protocol.Errors 对齐的常用子集）.
 */
public final class KafkaErrors {

    public static final short NONE = 0;
    public static final short OFFSET_OUT_OF_RANGE = 1;
    public static final short CORRUPT_MESSAGE = 2;
    public static final short UNKNOWN_TOPIC_OR_PARTITION = 3;
    public static final short MESSAGE_TOO_LARGE = 10;
    public static final short ILLEGAL_GENERATION = 22;
    public static final short INCONSISTENT_GROUP_PROTOCOL = 23;
    public static final short UNKNOWN_MEMBER_ID = 25;
    public static final short REBALANCE_IN_PROGRESS = 27;
    public static final short TOPIC_AUTHORIZATION_FAILED = 29;
    public static final short UNSUPPORTED_VERSION = 35;
    public static final short INVALID_TOPIC_EXCEPTION = 17;
    public static final short TOPIC_ALREADY_EXISTS = 36;
    public static final short INVALID_PARTITIONS = 37;
    public static final short UNKNOWN_TOPIC_ID = 100;
    public static final short UNSUPPORTED_COMPRESSION_TYPE = 76;
    public static final short NOT_COORDINATOR = 16;

    private KafkaErrors() {
    }
}
