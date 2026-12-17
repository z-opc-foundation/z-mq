package com.zifang.z.mq.kafka;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Kafka 协议层的一条记录（与 Kafka 客户端看到的 Record 一一对应）.
 */
public class KafkaRecord {

    private long offset;
    private long timestamp;
    /** true = LogAppendTime，false = CreateTime. */
    private boolean timestampType;
    private byte[] key;
    private byte[] value;
    private Map<String, byte[]> headers = new LinkedHashMap<>();

    public KafkaRecord() {
    }

    public KafkaRecord(byte[] key, byte[] value, long timestamp) {
        this.key = key;
        this.value = value;
        this.timestamp = timestamp;
    }

    public long getOffset() { return offset; }
    public void setOffset(long offset) { this.offset = offset; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public boolean isTimestampType() { return timestampType; }
    public void setTimestampType(boolean timestampType) { this.timestampType = timestampType; }

    public byte[] getKey() { return key; }
    public void setKey(byte[] key) { this.key = key; }

    public byte[] getValue() { return value; }
    public void setValue(byte[] value) { this.value = value; }

    public Map<String, byte[]> getHeaders() { return headers; }
    public void setHeaders(Map<String, byte[]> headers) {
        this.headers = headers == null ? new LinkedHashMap<>() : headers;
    }

    public void addHeader(String name, byte[] value) {
        if (headers == null) {
            headers = new LinkedHashMap<>();
        }
        headers.put(name, value);
    }
}
