package com.zifang.z.mq.kafka;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Kafka 协议二进制读取器（大端 + varint/zigzag + compact 编码）.
 */
public final class KafkaBuffer {

    private final byte[] buf;
    private int pos;
    private final int limit;

    public KafkaBuffer(byte[] buf) {
        this.buf = buf;
        this.pos = 0;
        this.limit = buf.length;
    }

    public int remaining() {
        return limit - pos;
    }

    public int position() {
        return pos;
    }

    public void skip(int n) {
        if (n < 0 || pos + n > limit) {
            throw new IllegalArgumentException("skip out of bounds: " + n + " remaining=" + remaining());
        }
        pos += n;
    }

    public byte readInt8() {
        ensure(1);
        return buf[pos++];
    }

    public short readInt16() {
        ensure(2);
        short v = (short) (((buf[pos] & 0xFF) << 8) | (buf[pos + 1] & 0xFF));
        pos += 2;
        return v;
    }

    public int readInt32() {
        ensure(4);
        int v = ((buf[pos] & 0xFF) << 24)
                | ((buf[pos + 1] & 0xFF) << 16)
                | ((buf[pos + 2] & 0xFF) << 8)
                | (buf[pos + 3] & 0xFF);
        pos += 4;
        return v;
    }

    public long readInt64() {
        ensure(8);
        long v = 0L;
        for (int i = 0; i < 8; i++) {
            v = (v << 8) | (buf[pos + i] & 0xFFL);
        }
        pos += 8;
        return v;
    }

    public boolean readBoolean() {
        return readInt8() != 0;
    }

    public int readUnsignedVarint() {
        int value = 0;
        int shift = 0;
        while (shift < 35) {
            byte b = readInt8();
            value |= (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return value;
            }
            shift += 7;
        }
        throw new IllegalArgumentException("malformed varint");
    }

    public int readVarint() {
        int raw = readUnsignedVarint();
        return (raw >>> 1) ^ -(raw & 1);
    }

    public long readUnsignedVarlong() {
        long value = 0L;
        int shift = 0;
        while (shift < 70) {
            byte b = readInt8();
            value |= (long) (b & 0x7F) << shift;
            if ((b & 0x80) == 0) {
                return value;
            }
            shift += 7;
        }
        throw new IllegalArgumentException("malformed varlong");
    }

    public long readVarlong() {
        long raw = readUnsignedVarlong();
        return (raw >>> 1) ^ -(raw & 1L);
    }

    public String readString() {
        short len = readInt16();
        if (len < 0) {
            return null;
        }
        ensure(len);
        String s = new String(buf, pos, len, StandardCharsets.UTF_8);
        pos += len;
        return s;
    }

    public byte[] readBytes() {
        int len = readInt32();
        if (len < 0) {
            return null;
        }
        ensure(len);
        byte[] out = new byte[len];
        System.arraycopy(buf, pos, out, 0, len);
        pos += len;
        return out;
    }

    public byte[] readVarintBytes() {
        int len = readVarint();
        if (len < 0) {
            return null;
        }
        ensure(len);
        byte[] out = new byte[len];
        System.arraycopy(buf, pos, out, 0, len);
        pos += len;
        return out;
    }

    public byte[] readRawBytes(int len) {
        if (len < 0) {
            throw new IllegalArgumentException("negative length: " + len);
        }
        ensure(len);
        byte[] out = new byte[len];
        System.arraycopy(buf, pos, out, 0, len);
        pos += len;
        return out;
    }

    public String readCompactNullableString() {
        int len = readUnsignedVarint();
        if (len == 0) {
            return null;
        }
        len -= 1;
        ensure(len);
        String s = new String(buf, pos, len, StandardCharsets.UTF_8);
        pos += len;
        return s;
    }

    /** 读取并跳过 flexible 版本的 tagged fields. */
    public void skipTaggedFields() {
        int count = readUnsignedVarint();
        for (int i = 0; i < count; i++) {
            int tag = readUnsignedVarint();
            int size = readUnsignedVarint();
            if (tag < 0 || size < 0) {
                throw new IllegalArgumentException("malformed tagged fields");
            }
            skip(size);
        }
    }

    private void ensure(int n) {
        if (n < 0 || pos + n > limit) {
            throw new IllegalArgumentException("buffer underflow: need " + n + " remaining=" + remaining());
        }
    }

    /**
     * Kafka 协议二进制写入器（大端，自动扩容）.
     */
    public static final class Writer {

        private final ByteArrayOutputStream out = new ByteArrayOutputStream(64);

        public byte[] toByteArray() {
            return out.toByteArray();
        }

        public int size() {
            return out.size();
        }

        public Writer writeInt8(int v) {
            out.write(v & 0xFF);
            return this;
        }

        public Writer writeInt16(int v) {
            out.write((v >>> 8) & 0xFF);
            out.write(v & 0xFF);
            return this;
        }

        public Writer writeInt32(int v) {
            out.write((v >>> 24) & 0xFF);
            out.write((v >>> 16) & 0xFF);
            out.write((v >>> 8) & 0xFF);
            out.write(v & 0xFF);
            return this;
        }

        public Writer writeInt64(long v) {
            for (int i = 7; i >= 0; i--) {
                out.write((int) ((v >>> (i * 8)) & 0xFF));
            }
            return this;
        }

        public Writer writeBoolean(boolean v) {
            return writeInt8(v ? 1 : 0);
        }

        public Writer writeRaw(byte[] bytes) {
            if (bytes != null && bytes.length > 0) {
                out.write(bytes, 0, bytes.length);
            }
            return this;
        }

        public Writer writeUnsignedVarint(int v) {
            int value = v;
            while ((value & ~0x7F) != 0) {
                out.write((value & 0x7F) | 0x80);
                value >>>= 7;
            }
            out.write(value);
            return this;
        }

        public Writer writeVarint(int v) {
            return writeUnsignedVarint((v << 1) ^ (v >> 31));
        }

        public Writer writeUnsignedVarlong(long v) {
            long value = v;
            while ((value & ~0x7FL) != 0) {
                out.write((int) ((value & 0x7F) | 0x80));
                value >>>= 7;
            }
            out.write((int) value);
            return this;
        }

        public Writer writeVarlong(long v) {
            return writeUnsignedVarlong((v << 1) ^ (v >> 63));
        }

        public Writer writeString(String s) {
            if (s == null) {
                return writeInt16(-1);
            }
            byte[] b = s.getBytes(StandardCharsets.UTF_8);
            writeInt16(b.length);
            return writeRaw(b);
        }

        public Writer writeBytes(byte[] b) {
            if (b == null) {
                return writeInt32(-1);
            }
            writeInt32(b.length);
            return writeRaw(b);
        }

        public Writer writeVarintBytes(byte[] b) {
            if (b == null) {
                return writeVarint(-1);
            }
            writeVarint(b.length);
            return writeRaw(b);
        }

        public Writer writeCompactNullableString(String s) {
            if (s == null) {
                return writeUnsignedVarint(0);
            }
            byte[] b = s.getBytes(StandardCharsets.UTF_8);
            writeUnsignedVarint(b.length + 1);
            return writeRaw(b);
        }

        public Writer writeCompactArraySize(int size) {
            return writeUnsignedVarint(size + 1);
        }

        public Writer writeEmptyTaggedFields() {
            return writeUnsignedVarint(0);
        }
    }
}
