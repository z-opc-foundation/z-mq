package com.zifang.z.mq.kafka;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kafka 线协议端到端自测：按真实 Kafka 帧格式组请求、解响应。
 */
class KafkaGatewayTest {

    // ==================== 内存后端 ====================

    static final class MemoryBackend implements KafkaBackend {
        final Map<String, Integer> partitionsByTopic = new ConcurrentHashMap<>();
        final Map<String, Map<Integer, List<KafkaRecord>>> data = new ConcurrentHashMap<>();
        final Map<String, Map<Integer, Long>> offsets = new ConcurrentHashMap<>();
        final AtomicLong nextProducer = new AtomicLong();

        @Override
        public List<String> listTopics() {
            return new ArrayList<>(new java.util.TreeMap<>(partitionsByTopic).keySet());
        }

        @Override
        public int partitionCount(String topic) {
            Integer n = partitionsByTopic.get(topic);
            return n == null ? -1 : n;
        }

        @Override
        public boolean createTopic(String topic, int partitions) {
            return partitionsByTopic.putIfAbsent(topic, partitions) == null;
        }

        @Override
        public boolean deleteTopic(String topic) {
            data.remove(topic);
            return partitionsByTopic.remove(topic) != null;
        }

        @Override
        public synchronized AppendResult append(String topic, int partition, List<KafkaRecord> records) {
            if (partitionCount(topic) < 0 || partition >= partitionCount(topic)) {
                return AppendResult.error(KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION, "unknown");
            }
            List<KafkaRecord> log = data.computeIfAbsent(topic, k -> new ConcurrentHashMap<>())
                    .computeIfAbsent(partition, k -> new ArrayList<>());
            long base = log.size();
            long[] offs = new long[records.size()];
            for (int i = 0; i < records.size(); i++) {
                KafkaRecord r = records.get(i);
                long off = log.size();
                r.setOffset(off);
                offs[i] = off;
                log.add(r);
            }
            return AppendResult.ok(base, offs);
        }

        @Override
        public FetchResult fetch(String topic, int partition, long fetchOffset, int maxRecords) {
            if (partitionCount(topic) < 0 || partition >= partitionCount(topic)) {
                return FetchResult.error(KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION, 0);
            }
            List<KafkaRecord> log = data.getOrDefault(topic, Collections.emptyMap())
                    .getOrDefault(partition, Collections.emptyList());
            long end = log.size();
            if (fetchOffset < 0 || fetchOffset > end) {
                return FetchResult.error(KafkaErrors.OFFSET_OUT_OF_RANGE, end);
            }
            int from = (int) fetchOffset;
            int to = Math.min(log.size(), from + maxRecords);
            return FetchResult.ok(new ArrayList<>(log.subList(from, to)), end, 0);
        }

        @Override
        public long logEndOffset(String topic, int partition) {
            List<KafkaRecord> log = data.getOrDefault(topic, Collections.emptyMap()).get(partition);
            return log == null ? 0 : log.size();
        }

        @Override
        public long logStartOffset(String topic, int partition) {
            return 0;
        }

        @Override
        public void commitOffset(String group, String topic, int partition, long offset, String metadata) {
            offsets.computeIfAbsent(group, k -> new ConcurrentHashMap<>()).put(partition, offset);
        }

        @Override
        public Map<Integer, OffsetData> fetchOffsets(String group, String topic) {
            Map<Integer, Long> m = offsets.get(group);
            if (m == null) {
                return Collections.emptyMap();
            }
            Map<Integer, OffsetData> out = new LinkedHashMap<>();
            for (Map.Entry<Integer, Long> e : m.entrySet()) {
                out.put(e.getKey(), new OffsetData(e.getValue(), null));
            }
            return out;
        }
    }

    // ==================== 帧构造 ====================

    private KafkaRequestHandler handler;
    private MemoryBackend backend;
    private KafkaConfig config;

    private void init() {
        if (handler != null) {
            return;
        }
        config = new KafkaConfig();
        config.setPort(9092);
        config.setAdvertisedHost("localhost");
        config.setAdvertisedPort(9092);
        config.setDefaultPartitions(3);
        backend = new MemoryBackend();
        handler = new KafkaRequestHandler(config, backend, new GroupCoordinator(500));
    }

    private byte[] request(short apiKey, short apiVersion, String clientId, KafkaBuffer.Writer body) {
        init();
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        w.writeInt16(apiKey);
        w.writeInt16(apiVersion);
        w.writeInt32(7);
        w.writeString(clientId);
        if (apiKey == KafkaRequestHandler.API_API_VERSIONS && apiVersion >= 3) {
            w.writeEmptyTaggedFields();
        }
        if (body != null) {
            w.writeRaw(body.toByteArray());
        }
        return w.toByteArray();
    }

    private KafkaBuffer response(byte[] frame) {
        byte[] raw = handler.handle(frame, "127.0.0.1");
        assertNotNull(raw);
        KafkaBuffer rb = new KafkaBuffer(raw);
        assertEquals(7, rb.readInt32(), "correlation id 必须原样回显");
        return rb;
    }

    // ==================== 用例 ====================

    @Test
    @DisplayName("ApiVersions v3（flexible 头/体）返回全部支持 API 与版本区间")
    void apiVersionsV3() {
        init();
        KafkaBuffer.Writer body = new KafkaBuffer.Writer();
        body.writeCompactNullableString("test-client");
        body.writeCompactNullableString("1.0");
        body.writeEmptyTaggedFields();
        byte[] frame = request(KafkaRequestHandler.API_API_VERSIONS, (short) 3, "test-client", body);
        KafkaBuffer rb = response(frame);
        assertEquals(0, rb.readInt16());
        int count = rb.readUnsignedVarint() - 1;
        Map<Short, short[]> versions = new HashMap<>();
        for (int i = 0; i < count; i++) {
            short key = rb.readInt16();
            short min = rb.readInt16();
            short max = rb.readInt16();
            rb.skipTaggedFields();
            versions.put(key, new short[]{min, max});
        }
        assertEquals(0, rb.readInt32()); // throttle
        rb.skipTaggedFields();
        assertTrue(versions.containsKey(KafkaRequestHandler.API_PRODUCE));
        assertArrayEquals(new short[]{0, 7}, versions.get(KafkaRequestHandler.API_PRODUCE));
        assertArrayEquals(new short[]{0, 6}, versions.get(KafkaRequestHandler.API_FETCH));
        assertArrayEquals(new short[]{0, 3}, versions.get(KafkaRequestHandler.API_API_VERSIONS));
    }

    @Test
    @DisplayName("Metadata v4 自动建 Topic 并返回 broker/分区信息")
    void metadataAutoCreatesTopic() {
        init();
        KafkaBuffer.Writer body = new KafkaBuffer.Writer();
        body.writeInt32(1);
        body.writeString("orders");
        body.writeBoolean(true);
        KafkaBuffer rb = response(request(KafkaRequestHandler.API_METADATA, (short) 4, "c", body));
        rb.readInt32(); // throttle
        int brokerCount = rb.readInt32();
        assertEquals(1, brokerCount);
        assertEquals(0, rb.readInt32()); // nodeId
        assertEquals("localhost", rb.readString());
        assertEquals(9092, rb.readInt32());
        rb.readString(); // rack
        assertEquals("z-mq-cluster", rb.readString());
        assertEquals(0, rb.readInt32()); // controllerId
        int topicCount = rb.readInt32();
        assertEquals(1, topicCount);
        assertEquals(0, rb.readInt16());
        assertEquals("orders", rb.readString());
        assertEquals(false, rb.readBoolean());
        int partCount = rb.readInt32();
        assertEquals(3, partCount);
        for (int p = 0; p < 3; p++) {
            assertEquals(p, rb.readInt32());
            assertEquals(0, rb.readInt32());
            assertEquals(1, rb.readInt32());
            assertEquals(0, rb.readInt32());
            assertEquals(1, rb.readInt32());
            assertEquals(0, rb.readInt32());
        }
        assertEquals(3, backend.partitionCount("orders"));
    }

    @Test
    @DisplayName("RecordBatch v2 编解码：key/value/headers/timestamp/offset 无损")
    void recordBatchRoundTrip() {
        KafkaRecord r1 = new KafkaRecord("k1".getBytes(StandardCharsets.UTF_8), "v1".getBytes(StandardCharsets.UTF_8), 1000L);
        r1.addHeader("h1", "hv".getBytes(StandardCharsets.UTF_8));
        r1.addHeader("h-null", null);
        r1.setOffset(10);
        KafkaRecord r2 = new KafkaRecord(null, "v2".getBytes(StandardCharsets.UTF_8), 1050L);
        r2.setOffset(11);
        byte[] batch = RecordBatchCodec.encodeBatch(java.util.Arrays.asList(r1, r2));
        List<KafkaRecord> decoded = RecordBatchCodec.decodeProduceRecords(batch);
        assertEquals(2, decoded.size());
        assertArrayEquals("k1".getBytes(StandardCharsets.UTF_8), decoded.get(0).getKey());
        assertArrayEquals("v1".getBytes(StandardCharsets.UTF_8), decoded.get(0).getValue());
        assertArrayEquals("hv".getBytes(StandardCharsets.UTF_8), decoded.get(0).getHeaders().get("h1"));
        assertNull(decoded.get(0).getHeaders().get("h-null"));
        assertEquals(1000L, decoded.get(0).getTimestamp());
        assertEquals(10, decoded.get(0).getOffset());
        assertNull(decoded.get(1).getKey());
        assertEquals(11, decoded.get(1).getOffset());
        assertEquals(1050L, decoded.get(1).getTimestamp());
    }

    @Test
    @DisplayName("Produce v7 → Fetch v6：写入 2 条并原样拉回，offset 连续")
    void produceThenFetch() {
        init();
        KafkaBuffer.Writer create = new KafkaBuffer.Writer();
        create.writeInt32(1);
        create.writeString("orders");
        create.writeBoolean(true);
        response(request(KafkaRequestHandler.API_METADATA, (short) 4, "c", create));

        KafkaRecord r1 = new KafkaRecord("k1".getBytes(StandardCharsets.UTF_8), "hello".getBytes(StandardCharsets.UTF_8), 5000L);
        r1.setOffset(0);
        r1.addHeader("trace", "abc".getBytes(StandardCharsets.UTF_8));
        KafkaRecord r2 = new KafkaRecord(null, "world".getBytes(StandardCharsets.UTF_8), 5001L);
        r2.setOffset(1);
        byte[] records = RecordBatchCodec.encodeBatch(java.util.Arrays.asList(r1, r2));

        KafkaBuffer.Writer produce = new KafkaBuffer.Writer();
        produce.writeString(null); // transactional_id
        produce.writeInt16(1); // acks
        produce.writeInt32(3000);
        produce.writeInt32(1);
        produce.writeString("orders");
        produce.writeInt32(1);
        produce.writeInt32(0);
        produce.writeBytes(records);
        KafkaBuffer pr = response(request(KafkaRequestHandler.API_PRODUCE, (short) 7, "p", produce));
        assertEquals(0, pr.readInt32()); // throttle
        assertEquals(1, pr.readInt32());
        assertEquals("orders", pr.readString());
        assertEquals(1, pr.readInt32());
        assertEquals(0, pr.readInt32());
        assertEquals(0, pr.readInt16());
        assertEquals(0L, pr.readInt64()); // base offset
        assertEquals(-1L, pr.readInt64()); // log append time
        assertEquals(0L, pr.readInt64()); // log start offset

        KafkaBuffer.Writer fetch = new KafkaBuffer.Writer();
        fetch.writeInt32(-1); // replica
        fetch.writeInt32(100);
        fetch.writeInt32(1);
        fetch.writeInt32(1024 * 1024);
        fetch.writeInt8(0);
        fetch.writeInt32(1);
        fetch.writeString("orders");
        fetch.writeInt32(1);
        fetch.writeInt32(0);
        fetch.writeInt64(0);
        fetch.writeInt64(0);
        fetch.writeInt32(1024 * 1024);
        KafkaBuffer fr = response(request(KafkaRequestHandler.API_FETCH, (short) 6, "c", fetch));
        assertEquals(0, fr.readInt32()); // throttle
        assertEquals(1, fr.readInt32());
        assertEquals("orders", fr.readString());
        assertEquals(1, fr.readInt32());
        assertEquals(0, fr.readInt32()); // partition
        assertEquals(0, fr.readInt16()); // error
        assertEquals(2L, fr.readInt64()); // high watermark
        assertEquals(2L, fr.readInt64()); // last stable
        assertEquals(0L, fr.readInt64()); // log start
        assertEquals(-1, fr.readInt32()); // aborted tx null
        byte[] fetched = fr.readBytes();
        assertNotNull(fetched);
        List<KafkaRecord> out = RecordBatchCodec.decodeProduceRecords(fetched);
        assertEquals(2, out.size());
        assertArrayEquals("hello".getBytes(StandardCharsets.UTF_8), out.get(0).getValue());
        assertArrayEquals("k1".getBytes(StandardCharsets.UTF_8), out.get(0).getKey());
        assertArrayEquals("abc".getBytes(StandardCharsets.UTF_8), out.get(0).getHeaders().get("trace"));
        assertEquals(0, out.get(0).getOffset());
        assertEquals(5000L, out.get(0).getTimestamp());
        assertArrayEquals("world".getBytes(StandardCharsets.UTF_8), out.get(1).getValue());
        assertEquals(1, out.get(1).getOffset());
    }

    @Test
    @DisplayName("Produce acks=0 不回包")
    void produceAcksZeroNoResponse() {
        init();
        backend.createTopic("t", 1);
        KafkaRecord r = new KafkaRecord(null, "x".getBytes(StandardCharsets.UTF_8), 1L);
        r.setOffset(0);
        byte[] records = RecordBatchCodec.encodeBatch(Collections.singletonList(r));
        KafkaBuffer.Writer produce = new KafkaBuffer.Writer();
        produce.writeString(null);
        produce.writeInt16(0);
        produce.writeInt32(1000);
        produce.writeInt32(1);
        produce.writeString("t");
        produce.writeInt32(1);
        produce.writeInt32(0);
        produce.writeBytes(records);
        byte[] frame = request(KafkaRequestHandler.API_PRODUCE, (short) 7, "p", produce);
        assertNull(handler.handle(frame, "127.0.0.1"));
    }

    @Test
    @DisplayName("ListOffsets v3 最新位点与 OffsetCommit/OffsetFetch 往返")
    void listOffsetsAndOffsets() {
        init();
        backend.createTopic("t", 1);
        KafkaRecord r = new KafkaRecord(null, "x".getBytes(StandardCharsets.UTF_8), 1L);
        r.setOffset(0);
        backend.append("t", 0, Collections.singletonList(r));

        KafkaBuffer.Writer lo = new KafkaBuffer.Writer();
        lo.writeInt32(-1);
        lo.writeInt8(0);
        lo.writeInt32(1);
        lo.writeString("t");
        lo.writeInt32(1);
        lo.writeInt32(0);
        lo.writeInt64(-1L);
        KafkaBuffer lr = response(request(KafkaRequestHandler.API_LIST_OFFSETS, (short) 3, "c", lo));
        assertEquals(0, lr.readInt32());
        assertEquals(1, lr.readInt32());
        assertEquals("t", lr.readString());
        assertEquals(1, lr.readInt32());
        assertEquals(0, lr.readInt32());
        assertEquals(0, lr.readInt16());
        assertEquals(-1L, lr.readInt64());
        assertEquals(1L, lr.readInt64());

        KafkaBuffer.Writer commit = new KafkaBuffer.Writer();
        commit.writeString("g1");
        commit.writeInt32(1);
        commit.writeString("m1");
        commit.writeInt32(1);
        commit.writeString("t");
        commit.writeInt32(1);
        commit.writeInt32(0);
        commit.writeInt64(1L);
        commit.writeInt64(System.currentTimeMillis());
        commit.writeString("meta");
        KafkaBuffer cr = response(request(KafkaRequestHandler.API_OFFSET_COMMIT, (short) 5, "c", commit));
        assertEquals(0, cr.readInt32());
        assertEquals(1, cr.readInt32());
        assertEquals("t", cr.readString());
        assertEquals(1, cr.readInt32());
        assertEquals(0, cr.readInt32());
        assertEquals(0, cr.readInt16());

        KafkaBuffer.Writer fetch = new KafkaBuffer.Writer();
        fetch.writeString("g1");
        fetch.writeInt32(1);
        fetch.writeString("t");
        fetch.writeInt32(1);
        fetch.writeInt32(0);
        KafkaBuffer ofr = response(request(KafkaRequestHandler.API_OFFSET_FETCH, (short) 4, "c", fetch));
        assertEquals(0, ofr.readInt32()); // throttle
        assertEquals(1, ofr.readInt32());
        assertEquals("t", ofr.readString());
        assertEquals(1, ofr.readInt32());
        assertEquals(0, ofr.readInt32());
        assertEquals(1L, ofr.readInt64());
        assertNull(ofr.readString());
        assertEquals(0, ofr.readInt16());
        assertEquals(0, ofr.readInt16()); // top-level error
    }

    @Test
    @DisplayName("FindCoordinator v2 / InitProducerId v1 / CreateTopics v3 / DeleteTopics v1 / ListGroups / DescribeGroups")
    void adminAndCoordinatorApis() {
        init();
        KafkaBuffer.Writer fc = new KafkaBuffer.Writer();
        fc.writeString("g1");
        fc.writeInt8(0);
        KafkaBuffer fcr = response(request(KafkaRequestHandler.API_FIND_COORDINATOR, (short) 2, "c", fc));
        assertEquals(0, fcr.readInt32());
        assertEquals(0, fcr.readInt16());
        assertNull(fcr.readString());
        assertEquals(0, fcr.readInt32());
        assertEquals("localhost", fcr.readString());
        assertEquals(9092, fcr.readInt32());

        KafkaBuffer.Writer ip = new KafkaBuffer.Writer();
        ip.writeString(null);
        ip.writeInt32(60000);
        KafkaBuffer ipr = response(request(KafkaRequestHandler.API_INIT_PRODUCER_ID, (short) 1, "c", ip));
        assertEquals(0, ipr.readInt32());
        assertEquals(0, ipr.readInt16());
        assertTrue(ipr.readInt64() >= 0);
        assertEquals(0, ipr.readInt16());

        KafkaBuffer.Writer ct = new KafkaBuffer.Writer();
        ct.writeInt32(1);
        ct.writeString("new-topic");
        ct.writeInt32(2);
        ct.writeInt16(1);
        ct.writeInt32(0); // replica assignment
        ct.writeInt32(0); // configs
        ct.writeInt32(3000);
        ct.writeBoolean(false);
        KafkaBuffer ctr = response(request(KafkaRequestHandler.API_CREATE_TOPICS, (short) 3, "c", ct));
        assertEquals(0, ctr.readInt32());
        assertEquals(1, ctr.readInt32());
        assertEquals("new-topic", ctr.readString());
        assertEquals(0, ctr.readInt16());
        assertNull(ctr.readString());
        assertEquals(2, backend.partitionCount("new-topic"));

        KafkaBuffer.Writer lg = new KafkaBuffer.Writer();
        KafkaBuffer lgr = response(request(KafkaRequestHandler.API_LIST_GROUPS, (short) 2, "c", lg));
        assertEquals(0, lgr.readInt32());
        assertEquals(0, lgr.readInt16());
        assertEquals(0, lgr.readInt32());

        KafkaBuffer.Writer dt = new KafkaBuffer.Writer();
        dt.writeInt32(1);
        dt.writeString("new-topic");
        dt.writeInt32(3000);
        KafkaBuffer dtr = response(request(KafkaRequestHandler.API_DELETE_TOPICS, (short) 1, "c", dt));
        assertEquals(0, dtr.readInt32());
        assertEquals(1, dtr.readInt32());
        assertEquals("new-topic", dtr.readString());
        assertEquals(0, dtr.readInt16());
        assertEquals(-1, backend.partitionCount("new-topic"));
    }

    @Test
    @DisplayName("JoinGroup v4 / SyncGroup v2 / Heartbeat v2 / DescribeGroups v1 / LeaveGroup v2 全链路")
    void consumerGroupLifecycle() {
        init();
        byte[] memberMeta = "subscription".getBytes(StandardCharsets.UTF_8);
        KafkaBuffer.Writer join = new KafkaBuffer.Writer();
        join.writeString("g1");
        join.writeInt32(10000);
        join.writeInt32(10000);
        join.writeString("");
        join.writeString("consumer");
        join.writeInt32(1);
        join.writeString("range");
        join.writeBytes(memberMeta);
        KafkaBuffer jr = response(request(KafkaRequestHandler.API_JOIN_GROUP, (short) 4, "c", join));
        assertEquals(0, jr.readInt32()); // throttle
        assertEquals(0, jr.readInt16());
        assertEquals(1, jr.readInt32()); // generation
        assertEquals("range", jr.readString());
        String leader = jr.readString();
        String memberId = jr.readString();
        assertEquals(leader, memberId);
        assertTrue(memberId.startsWith("c-"));
        assertEquals(1, jr.readInt32());
        assertEquals(memberId, jr.readString());
        assertArrayEquals(memberMeta, jr.readBytes());

        byte[] assignment = "assign-0".getBytes(StandardCharsets.UTF_8);
        KafkaBuffer.Writer sync = new KafkaBuffer.Writer();
        sync.writeString("g1");
        sync.writeInt32(1);
        sync.writeString(memberId);
        sync.writeInt32(1);
        sync.writeString(memberId);
        sync.writeBytes(assignment);
        KafkaBuffer sr = response(request(KafkaRequestHandler.API_SYNC_GROUP, (short) 2, "c", sync));
        assertEquals(0, sr.readInt32());
        assertEquals(0, sr.readInt16());
        assertArrayEquals(assignment, sr.readBytes());

        KafkaBuffer.Writer hb = new KafkaBuffer.Writer();
        hb.writeString("g1");
        hb.writeInt32(1);
        hb.writeString(memberId);
        KafkaBuffer hr = response(request(KafkaRequestHandler.API_HEARTBEAT, (short) 2, "c", hb));
        assertEquals(0, hr.readInt32());
        assertEquals(0, hr.readInt16());

        KafkaBuffer.Writer dg = new KafkaBuffer.Writer();
        dg.writeInt32(1);
        dg.writeString("g1");
        KafkaBuffer dgr = response(request(KafkaRequestHandler.API_DESCRIBE_GROUPS, (short) 1, "c", dg));
        assertEquals(0, dgr.readInt32());
        assertEquals(1, dgr.readInt32());
        assertEquals(0, dgr.readInt16());
        assertEquals("g1", dgr.readString());
        assertEquals("Stable", dgr.readString());
        assertEquals("consumer", dgr.readString());
        assertEquals("range", dgr.readString());
        assertEquals(1, dgr.readInt32());
        assertEquals(memberId, dgr.readString());
        assertEquals("c", dgr.readString());
        assertEquals("127.0.0.1", dgr.readString());
        assertArrayEquals(memberMeta, dgr.readBytes());
        assertArrayEquals(assignment, dgr.readBytes());

        KafkaBuffer.Writer leave = new KafkaBuffer.Writer();
        leave.writeString("g1");
        leave.writeString(memberId);
        KafkaBuffer lv = response(request(KafkaRequestHandler.API_LEAVE_GROUP, (short) 2, "c", leave));
        assertEquals(0, lv.readInt32());
        assertEquals(0, lv.readInt16());
    }
}
