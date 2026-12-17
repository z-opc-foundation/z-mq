package com.zifang.z.mq.kafka;

/**
 * Kafka 协议处理异常，携带 Kafka 错误码.
 */
public class KafkaProtocolException extends RuntimeException {

    private final short errorCode;

    public KafkaProtocolException(short errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
    }

    public short getErrorCode() {
        return errorCode;
    }
}
