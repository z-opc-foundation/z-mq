package com.zifang.z.mq.kafka;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.CRC32C;
import java.util.zip.GZIPInputStream;

/**
 * Kafka 记录集编解码：RecordBatch v2（magic=2）编解码 + 旧版 MessageSet v0/v1 解析.
 */
public final class RecordBatchCodec {

    private static final int RECORD_BATCH_HEADER_AFTER_LENGTH = 49;
    private static final int LOG_OVERHEAD = 61;

    private RecordBatchCodec() {
    }

    /**
     * 把一组记录编码成单个 RecordBatch v2.
     */
    public static byte[] encodeBatch(List<KafkaRecord> records) {
        if (records == null || records.isEmpty()) {
            return new byte[0];
        }
        long baseOffset = records.get(0).getOffset();
        long baseTimestamp = records.get(0).getTimestamp();
        long maxTimestamp = baseTimestamp;
        for (KafkaRecord r : records) {
            if (r.getTimestamp() > maxTimestamp) {
                maxTimestamp = r.getTimestamp();
            }
        }

        KafkaBuffer.Writer recWriter = new KafkaBuffer.Writer();
        for (int i = 0; i < records.size(); i++) {
            KafkaRecord r = records.get(i);
            KafkaBuffer.Writer one = new KafkaBuffer.Writer();
            one.writeInt8(0); // attributes
            one.writeVarlong(r.getTimestamp() - baseTimestamp);
            one.writeVarint(i);
            one.writeVarintBytes(r.getKey());
            one.writeVarintBytes(r.getValue());
            Map<String, byte[]> headers = r.getHeaders();
            one.writeVarint(headers == null ? 0 : headers.size());
            if (headers != null) {
                for (Map.Entry<String, byte[]> h : headers.entrySet()) {
                    byte[] name = h.getKey().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    one.writeVarint(name.length);
                    one.writeRaw(name);
                    one.writeVarintBytes(h.getValue());
                }
            }
            byte[] recBytes = one.toByteArray();
            recWriter.writeVarint(recBytes.length);
            recWriter.writeRaw(recBytes);
        }
        byte[] recordsBytes = recWriter.toByteArray();

        int batchLength = RECORD_BATCH_HEADER_AFTER_LENGTH + recordsBytes.length;
        KafkaBuffer.Writer full = new KafkaBuffer.Writer();
        full.writeInt64(baseOffset);
        full.writeInt32(batchLength);
        full.writeInt32(0); // partitionLeaderEpoch
        full.writeInt8(2); // magic
        int crcPos = full.size();
        full.writeInt32(0); // crc placeholder
        full.writeInt16(0); // attributes: no compression, CreateTime
        full.writeInt32(records.size() - 1); // lastOffsetDelta
        full.writeInt64(baseTimestamp);
        full.writeInt64(maxTimestamp);
        full.writeInt64(-1L); // producerId
        full.writeInt16(-1); // producerEpoch
        full.writeInt32(-1); // baseSequence
        full.writeInt32(records.size());
        full.writeRaw(recordsBytes);

        byte[] all = full.toByteArray();
        CRC32C crc = new CRC32C();
        crc.update(all, crcPos + 4, all.length - (crcPos + 4));
        int crcValue = (int) crc.getValue();
        all[crcPos] = (byte) (crcValue >>> 24);
        all[crcPos + 1] = (byte) (crcValue >>> 16);
        all[crcPos + 2] = (byte) (crcValue >>> 8);
        all[crcPos + 3] = (byte) crcValue;
        return all;
    }

    /**
     * 解析 Produce 请求中的 records 字段（可能是 RecordBatch v2 或旧版 MessageSet）.
     */
    public static List<KafkaRecord> decodeProduceRecords(byte[] data) {
        if (data == null || data.length == 0) {
            return new ArrayList<>();
        }
        if (data.length >= 17 && data[16] == 2) {
            return decodeRecordBatches(data);
        }
        if (data.length >= 17 && (data[16] == 0 || data[16] == 1)) {
            return decodeLegacyMessageSet(data);
        }
        // 兼容：直接是裸 RecordBatch（magic 位置不在 16 时按无前缀处理会失败，报损坏）
        throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "unsupported record format");
    }

    private static List<KafkaRecord> decodeRecordBatches(byte[] data) {
        List<KafkaRecord> out = new ArrayList<>();
        KafkaBuffer buf = new KafkaBuffer(data);
        while (buf.remaining() >= LOG_OVERHEAD) {
            int batchStart = buf.position();
            long baseOffset = buf.readInt64();
            int batchLength = buf.readInt32();
            int total = 12 + batchLength;
            if (batchLength < RECORD_BATCH_HEADER_AFTER_LENGTH || batchStart + total > data.length) {
                throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "invalid batch length: " + batchLength);
            }
            int payloadStart = buf.position();
            buf.readInt32(); // partitionLeaderEpoch
            byte magic = buf.readInt8();
            if (magic != 2) {
                throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "expect magic 2, got " + magic);
            }
            int crcOffset = buf.position();
            int storedCrc = buf.readInt32();
            CRC32C crc = new CRC32C();
            crc.update(data, crcOffset + 4, batchStart + total - (crcOffset + 4));
            if ((int) crc.getValue() != storedCrc) {
                throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "record batch crc mismatch");
            }
            int attributes = buf.readInt16();
            int compression = attributes & 0x07;
            boolean logAppendTime = (attributes & 0x08) != 0;
            buf.readInt32(); // lastOffsetDelta
            long baseTimestamp = buf.readInt64();
            buf.readInt64(); // maxTimestamp
            buf.readInt64(); // producerId
            buf.readInt16(); // producerEpoch
            buf.readInt32(); // baseSequence
            int recordCount = buf.readInt32();
            if (recordCount < 0) {
                throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "negative record count");
            }

            byte[] recordPayload;
            int recordsBytesLen = batchStart + total - buf.position();
            if (compression == 0) {
                parseRecords(buf, recordCount, baseOffset, baseTimestamp, logAppendTime, out, batchStart + total);
                buf.skip(batchStart + total - buf.position());
            } else {
                recordPayload = new byte[recordsBytesLen];
                System.arraycopy(data, buf.position(), recordPayload, 0, recordsBytesLen);
                buf.skip(recordsBytesLen);
                if (compression != 1) {
                    throw new KafkaProtocolException(KafkaErrors.UNSUPPORTED_COMPRESSION_TYPE,
                            "compression type " + compression + " not supported");
                }
                byte[] inflated = gunzip(recordPayload);
                KafkaBuffer inner = new KafkaBuffer(inflated);
                parseRecords(inner, recordCount, baseOffset, baseTimestamp, logAppendTime, out, inflated.length);
            }
        }
        return out;
    }

    private static void parseRecords(KafkaBuffer buf, int recordCount, long baseOffset, long baseTimestamp,
                                     boolean logAppendTime, List<KafkaRecord> out, int limit) {
        for (int i = 0; i < recordCount; i++) {
            int recSize = buf.readVarint();
            int recEnd = buf.position() + recSize;
            if (recSize < 0 || recEnd > limit) {
                throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "invalid record size");
            }
            buf.readInt8(); // attributes
            long tsDelta = buf.readVarlong();
            int offsetDelta = buf.readVarint();
            byte[] key = buf.readVarintBytes();
            byte[] value = buf.readVarintBytes();
            int headerCount = buf.readVarint();
            Map<String, byte[]> headers = new LinkedHashMap<>();
            for (int h = 0; h < headerCount; h++) {
                int nameLen = buf.readVarint();
                if (nameLen < 0 || nameLen > buf.remaining()) {
                    throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "invalid header name length");
                }
                byte[] nameBytes = buf.readRawBytes(nameLen);
                String headerName = new String(nameBytes, java.nio.charset.StandardCharsets.UTF_8);
                byte[] headerValue = buf.readVarintBytes();
                headers.put(headerName, headerValue);
            }
            if (recEnd < buf.position()) {
                throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "record overrun");
            }
            buf.skip(recEnd - buf.position());
            KafkaRecord r = new KafkaRecord(key, value, baseTimestamp + tsDelta);
            r.setOffset(baseOffset + offsetDelta);
            r.setTimestampType(logAppendTime);
            r.setHeaders(headers);
            out.add(r);
        }
    }

    private static List<KafkaRecord> decodeLegacyMessageSet(byte[] data) {
        List<KafkaRecord> out = new ArrayList<>();
        KafkaBuffer buf = new KafkaBuffer(data);
        long now = System.currentTimeMillis();
        while (buf.remaining() >= 12) {
            long offset = buf.readInt64();
            int size = buf.readInt32();
            if (size <= 0 || buf.remaining() < size) {
                break;
            }
            int end = buf.position() + size;
            buf.readInt32(); // crc
            byte magic = buf.readInt8();
            buf.readInt8(); // attributes
            long timestamp = magic >= 1 ? buf.readInt64() : now;
            byte[] key = buf.readBytes();
            byte[] value = buf.readBytes();
            KafkaRecord r = new KafkaRecord(key, value, timestamp);
            r.setOffset(offset);
            out.add(r);
            if (end > buf.position()) {
                buf.skip(end - buf.position());
            }
        }
        return out;
    }

    private static byte[] gunzip(byte[] data) {
        try (GZIPInputStream in = new GZIPInputStream(new ByteArrayInputStream(data));
             ByteArrayOutputStream bos = new ByteArrayOutputStream()) {
            byte[] tmp = new byte[4096];
            int n;
            while ((n = in.read(tmp)) >= 0) {
                bos.write(tmp, 0, n);
            }
            return bos.toByteArray();
        } catch (IOException e) {
            throw new KafkaProtocolException(KafkaErrors.CORRUPT_MESSAGE, "gzip decode failed: " + e.getMessage());
        }
    }
}
