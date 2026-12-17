package com.zifang.z.mq.kafka;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Kafka 协议请求处理器：解析请求帧、分发到后端/组协调器、编码响应.
 * <p>
 * 支持的协议版本刻意停留在各 API 的「非 flexible 最高版」：客户端经 ApiVersions 协商后
 * 不会使用 compact/tagged fields 编码（ApiVersions v3 除外，它单独实现了 flexible 解析）。
 */
public class KafkaRequestHandler {

    public static final short API_PRODUCE = 0;
    public static final short API_FETCH = 1;
    public static final short API_LIST_OFFSETS = 2;
    public static final short API_METADATA = 3;
    public static final short API_OFFSET_COMMIT = 8;
    public static final short API_OFFSET_FETCH = 9;
    public static final short API_FIND_COORDINATOR = 10;
    public static final short API_JOIN_GROUP = 11;
    public static final short API_HEARTBEAT = 12;
    public static final short API_LEAVE_GROUP = 13;
    public static final short API_SYNC_GROUP = 14;
    public static final short API_DESCRIBE_GROUPS = 15;
    public static final short API_LIST_GROUPS = 16;
    public static final short API_API_VERSIONS = 18;
    public static final short API_CREATE_TOPICS = 19;
    public static final short API_DELETE_TOPICS = 20;
    public static final short API_INIT_PRODUCER_ID = 22;

    /** apiKey → {minVersion, maxVersion}，顺序即 ApiVersions 返回顺序。 */
    private static final Map<Short, short[]> SUPPORTED = new LinkedHashMap<>();

    static {
        SUPPORTED.put(API_PRODUCE, new short[]{0, 7});
        SUPPORTED.put(API_FETCH, new short[]{0, 6});
        SUPPORTED.put(API_LIST_OFFSETS, new short[]{0, 3});
        SUPPORTED.put(API_METADATA, new short[]{0, 4});
        SUPPORTED.put(API_OFFSET_COMMIT, new short[]{0, 5});
        SUPPORTED.put(API_OFFSET_FETCH, new short[]{0, 4});
        SUPPORTED.put(API_FIND_COORDINATOR, new short[]{0, 2});
        SUPPORTED.put(API_JOIN_GROUP, new short[]{0, 4});
        SUPPORTED.put(API_SYNC_GROUP, new short[]{0, 2});
        SUPPORTED.put(API_HEARTBEAT, new short[]{0, 2});
        SUPPORTED.put(API_LEAVE_GROUP, new short[]{0, 2});
        SUPPORTED.put(API_DESCRIBE_GROUPS, new short[]{0, 1});
        SUPPORTED.put(API_LIST_GROUPS, new short[]{0, 2});
        SUPPORTED.put(API_API_VERSIONS, new short[]{0, 3});
        SUPPORTED.put(API_CREATE_TOPICS, new short[]{0, 3});
        SUPPORTED.put(API_DELETE_TOPICS, new short[]{0, 3});
        SUPPORTED.put(API_INIT_PRODUCER_ID, new short[]{0, 1});
    }

    private final KafkaConfig config;
    private final KafkaBackend backend;
    private final GroupCoordinator coordinator;
    private final AtomicLong producerIdSeq = new AtomicLong(1000);

    public KafkaRequestHandler(KafkaConfig config, KafkaBackend backend, GroupCoordinator coordinator) {
        this.config = config;
        this.backend = backend;
        this.coordinator = coordinator;
    }

    /**
     * 处理一帧完整请求（4 字节长度前缀已剥离）.
     *
     * @return 完整响应帧内容（含 correlationId 头）；{@code null} 表示该请求无需响应（如 acks=0 的 Produce）
     */
    public byte[] handle(byte[] frame, String clientHost) {
        KafkaBuffer buf = new KafkaBuffer(frame);
        short apiKey;
        short apiVersion;
        int correlationId;
        String clientId;
        try {
            apiKey = buf.readInt16();
            apiVersion = buf.readInt16();
            correlationId = buf.readInt32();
            clientId = buf.readString();
            if (apiKey == API_API_VERSIONS && apiVersion >= 3) {
                buf.skipTaggedFields();
            }
        } catch (RuntimeException e) {
            return null;
        }

        byte[] body;
        try {
            short[] range = SUPPORTED.get(apiKey);
            if (range == null || apiVersion < range[0] || apiVersion > range[1]) {
                body = unsupportedVersionBody(apiKey, apiVersion);
            } else {
                switch (apiKey) {
                    case API_API_VERSIONS:
                        body = handleApiVersions(apiVersion);
                        break;
                    case API_METADATA:
                        body = handleMetadata(apiVersion, buf);
                        break;
                    case API_PRODUCE:
                        body = handleProduce(apiVersion, buf);
                        break;
                    case API_FETCH:
                        body = handleFetch(apiVersion, buf);
                        break;
                    case API_LIST_OFFSETS:
                        body = handleListOffsets(apiVersion, buf);
                        break;
                    case API_FIND_COORDINATOR:
                        body = handleFindCoordinator(apiVersion, buf);
                        break;
                    case API_JOIN_GROUP:
                        body = handleJoinGroup(apiVersion, buf, clientId, clientHost);
                        break;
                    case API_SYNC_GROUP:
                        body = handleSyncGroup(apiVersion, buf);
                        break;
                    case API_HEARTBEAT:
                        body = handleHeartbeat(apiVersion, buf);
                        break;
                    case API_LEAVE_GROUP:
                        body = handleLeaveGroup(apiVersion, buf);
                        break;
                    case API_OFFSET_COMMIT:
                        body = handleOffsetCommit(apiVersion, buf);
                        break;
                    case API_OFFSET_FETCH:
                        body = handleOffsetFetch(apiVersion, buf);
                        break;
                    case API_CREATE_TOPICS:
                        body = handleCreateTopics(apiVersion, buf);
                        break;
                    case API_DELETE_TOPICS:
                        body = handleDeleteTopics(apiVersion, buf);
                        break;
                    case API_INIT_PRODUCER_ID:
                        body = handleInitProducerId(apiVersion, buf);
                        break;
                    case API_DESCRIBE_GROUPS:
                        body = handleDescribeGroups(apiVersion, buf);
                        break;
                    case API_LIST_GROUPS:
                        body = handleListGroups(apiVersion, buf);
                        break;
                    default:
                        body = unsupportedVersionBody(apiKey, apiVersion);
                        break;
                }
            }
        } catch (KafkaProtocolException e) {
            body = errorOnlyBody(apiKey, apiVersion, e.getErrorCode());
        } catch (RuntimeException e) {
            body = errorOnlyBody(apiKey, apiVersion, KafkaErrors.CORRUPT_MESSAGE);
        }
        if (body == null) {
            return null;
        }
        KafkaBuffer.Writer out = new KafkaBuffer.Writer();
        out.writeInt32(correlationId);
        out.writeRaw(body);
        return out.toByteArray();
    }

    // ==================== ApiVersions ====================

    private byte[] handleApiVersions(short version) {
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 3) {
            w.writeInt16(KafkaErrors.NONE);
            w.writeCompactArraySize(SUPPORTED.size());
            for (Map.Entry<Short, short[]> e : SUPPORTED.entrySet()) {
                w.writeInt16(e.getKey());
                w.writeInt16(e.getValue()[0]);
                w.writeInt16(e.getValue()[1]);
                w.writeEmptyTaggedFields();
            }
            w.writeInt32(0);
            w.writeEmptyTaggedFields();
            return w.toByteArray();
        }
        w.writeInt16(KafkaErrors.NONE);
        w.writeInt32(SUPPORTED.size());
        for (Map.Entry<Short, short[]> e : SUPPORTED.entrySet()) {
            w.writeInt16(e.getKey());
            w.writeInt16(e.getValue()[0]);
            w.writeInt16(e.getValue()[1]);
        }
        if (version >= 1) {
            w.writeInt32(0);
        }
        return w.toByteArray();
    }

    private byte[] unsupportedVersionBody(short apiKey, short apiVersion) {
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (apiKey == API_API_VERSIONS) {
            w.writeInt16(KafkaErrors.UNSUPPORTED_VERSION);
            if (apiVersion >= 3) {
                w.writeCompactArraySize(0);
                w.writeInt32(0);
                w.writeEmptyTaggedFields();
            } else {
                w.writeInt32(0);
                if (apiVersion >= 1) {
                    w.writeInt32(0);
                }
            }
        } else {
            w.writeInt16(KafkaErrors.UNSUPPORTED_VERSION);
        }
        return w.toByteArray();
    }

    /** 已知 API 解析/执行失败时尽量按响应体最小形态回错误码（ApiVersions 单独处理更稳）。 */
    private byte[] errorOnlyBody(short apiKey, short apiVersion, short errorCode) {
        if (apiKey == API_API_VERSIONS) {
            return unsupportedVersionBody(apiKey, apiVersion);
        }
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        w.writeInt16(errorCode);
        return w.toByteArray();
    }

    // ==================== Metadata ====================

    private byte[] handleMetadata(short version, KafkaBuffer buf) {
        List<String> requested = null;
        if (version == 0) {
            int n = buf.readInt32();
            if (n > 0) {
                requested = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    requested.add(buf.readString());
                }
            }
        } else {
            int n = buf.readInt32();
            if (n >= 0) {
                requested = new ArrayList<>();
                for (int i = 0; i < n; i++) {
                    requested.add(buf.readString());
                }
            }
        }
        boolean allowAutoCreate = true;
        if (version >= 4 && buf.remaining() >= 1) {
            allowAutoCreate = buf.readBoolean();
        }

        List<String> topics;
        if (requested == null || requested.isEmpty()) {
            topics = new ArrayList<>(backend.listTopics());
        } else {
            topics = requested;
        }

        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 3) {
            w.writeInt32(0); // throttle_time_ms
        }
        // brokers
        w.writeInt32(1);
        w.writeInt32(config.getBrokerId());
        w.writeString(config.getAdvertisedHost());
        w.writeInt32(config.getAdvertisedPort());
        if (version >= 1) {
            w.writeString(null); // rack
        }
        if (version >= 2) {
            w.writeString(config.getClusterId());
        }
        if (version >= 1) {
            w.writeInt32(config.getBrokerId()); // controller_id
        }
        w.writeInt32(topics.size());
        for (String topic : topics) {
            int partitions = backend.partitionCount(topic);
            short err = KafkaErrors.NONE;
            if (partitions < 0) {
                if (config.isAutoCreateTopics() && allowAutoCreate) {
                    backend.createTopic(topic, Math.max(1, config.getDefaultPartitions()));
                    partitions = backend.partitionCount(topic);
                }
                if (partitions < 0) {
                    err = KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION;
                    partitions = 0;
                }
            }
            w.writeInt16(err);
            w.writeString(topic);
            if (version >= 1) {
                w.writeBoolean(false); // is_internal
            }
            w.writeInt32(partitions);
            for (int p = 0; p < partitions; p++) {
                w.writeInt32(p);
                w.writeInt32(config.getBrokerId()); // leader
                w.writeInt32(1);
                w.writeInt32(config.getBrokerId()); // replicas
                w.writeInt32(1);
                w.writeInt32(config.getBrokerId()); // isr
            }
        }
        return w.toByteArray();
    }

    // ==================== Produce ====================

    private byte[] handleProduce(short version, KafkaBuffer buf) {
        if (version >= 3) {
            buf.readString(); // transactional_id
        }
        short acks = buf.readInt16();
        buf.readInt32(); // timeout_ms

        int topicCount = buf.readInt32();
        List<TopicProduceResult> results = new ArrayList<>(topicCount);
        for (int t = 0; t < topicCount; t++) {
            String topic = buf.readString();
            int partCount = buf.readInt32();
            TopicProduceResult tr = new TopicProduceResult(topic);
            for (int p = 0; p < partCount; p++) {
                int partition = buf.readInt32();
                byte[] recordsBytes = buf.readBytes();
                PartProduceResult pr = new PartProduceResult(partition);
                if (backend.partitionCount(topic) < 0) {
                    pr.errorCode = KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION;
                    pr.errorMessage = "Unknown topic " + topic;
                } else {
                    try {
                        List<KafkaRecord> records = RecordBatchCodec.decodeProduceRecords(recordsBytes);
                        List<KafkaRecord> cleaned = new ArrayList<>(records.size());
                        for (KafkaRecord r : records) {
                            cleaned.add(r);
                        }
                        KafkaBackend.AppendResult ar = backend.append(topic, partition, cleaned);
                        pr.errorCode = ar.errorCode;
                        pr.baseOffset = ar.baseOffset;
                        pr.errorMessage = ar.errorMessage;
                    } catch (KafkaProtocolException e) {
                        pr.errorCode = e.getErrorCode();
                        pr.errorMessage = e.getMessage();
                    }
                }
                tr.partitions.add(pr);
            }
            results.add(tr);
        }

        if (acks == 0) {
            return null;
        }
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0); // throttle
        }
        w.writeInt32(results.size());
        for (TopicProduceResult tr : results) {
            w.writeString(tr.topic);
            w.writeInt32(tr.partitions.size());
            for (PartProduceResult pr : tr.partitions) {
                w.writeInt32(pr.partition);
                w.writeInt16(pr.errorCode);
                w.writeInt64(pr.baseOffset);
                if (version >= 2) {
                    w.writeInt64(-1L); // log_append_time_ms
                }
                if (version >= 5) {
                    w.writeInt64(0L); // log_start_offset
                }
            }
        }
        return w.toByteArray();
    }

    private static final class TopicProduceResult {
        final String topic;
        final List<PartProduceResult> partitions = new ArrayList<>();

        TopicProduceResult(String topic) {
            this.topic = topic;
        }
    }

    private static final class PartProduceResult {
        final int partition;
        short errorCode;
        long baseOffset = -1L;
        String errorMessage;

        PartProduceResult(int partition) {
            this.partition = partition;
        }
    }

    // ==================== Fetch ====================

    private byte[] handleFetch(short version, KafkaBuffer buf) {
        buf.readInt32(); // replica_id
        buf.readInt32(); // max_wait_ms
        buf.readInt32(); // min_bytes
        if (version >= 3) {
            buf.readInt32(); // max_bytes
        }
        if (version >= 4) {
            buf.readInt8(); // isolation_level
        }
        int topicCount = buf.readInt32();
        List<TopicFetchResult> results = new ArrayList<>(topicCount);
        for (int t = 0; t < topicCount; t++) {
            String topic = buf.readString();
            int partCount = buf.readInt32();
            TopicFetchResult tr = new TopicFetchResult(topic);
            for (int p = 0; p < partCount; p++) {
                int partition = buf.readInt32();
                long fetchOffset = buf.readInt64();
                if (version >= 5) {
                    buf.readInt64(); // log_start_offset
                }
                buf.readInt32(); // partition_max_bytes
                PartFetchResult pr = new PartFetchResult(partition);
                try {
                    KafkaBackend.FetchResult fr = backend.fetch(topic, partition, fetchOffset, config.getMaxFetchRecords());
                    pr.errorCode = fr.errorCode;
                    pr.highWatermark = fr.highWatermark;
                    pr.logStartOffset = fr.logStartOffset;
                    pr.records = fr.records;
                } catch (KafkaProtocolException e) {
                    pr.errorCode = e.getErrorCode();
                    pr.highWatermark = backend.logEndOffset(topic, partition);
                }
                tr.partitions.add(pr);
            }
            results.add(tr);
        }
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0); // throttle
        }
        w.writeInt32(results.size());
        for (TopicFetchResult tr : results) {
            w.writeString(tr.topic);
            w.writeInt32(tr.partitions.size());
            for (PartFetchResult pr : tr.partitions) {
                w.writeInt32(pr.partition);
                w.writeInt16(pr.errorCode);
                w.writeInt64(pr.highWatermark);
                if (version >= 4) {
                    w.writeInt64(pr.highWatermark); // last_stable_offset
                }
                if (version >= 5) {
                    w.writeInt64(pr.logStartOffset);
                }
                if (version >= 4) {
                    w.writeInt32(-1); // aborted_transactions null
                }
                byte[] recordsBytes = (pr.records == null || pr.records.isEmpty())
                        ? null : RecordBatchCodec.encodeBatch(pr.records);
                w.writeBytes(recordsBytes);
            }
        }
        return w.toByteArray();
    }

    private static final class TopicFetchResult {
        final String topic;
        final List<PartFetchResult> partitions = new ArrayList<>();

        TopicFetchResult(String topic) {
            this.topic = topic;
        }
    }

    private static final class PartFetchResult {
        final int partition;
        short errorCode;
        long highWatermark;
        long logStartOffset;
        List<KafkaRecord> records = Collections.emptyList();

        PartFetchResult(int partition) {
            this.partition = partition;
        }
    }

    // ==================== ListOffsets ====================

    private byte[] handleListOffsets(short version, KafkaBuffer buf) {
        buf.readInt32(); // replica_id
        if (version >= 2) {
            buf.readInt8(); // isolation_level
        }
        int topicCount = buf.readInt32();
        List<TopicOffsetResult> results = new ArrayList<>(topicCount);
        for (int t = 0; t < topicCount; t++) {
            String topic = buf.readString();
            int partCount = buf.readInt32();
            TopicOffsetResult tr = new TopicOffsetResult(topic);
            for (int p = 0; p < partCount; p++) {
                int partition = buf.readInt32();
                long timestamp = buf.readInt64();
                int maxNumOffsets = 1;
                if (version == 0) {
                    maxNumOffsets = buf.readInt32();
                }
                PartOffsetResult pr = new PartOffsetResult(partition);
                int partitions = backend.partitionCount(topic);
                if (partitions < 0 || partition < 0 || partition >= partitions) {
                    pr.errorCode = KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION;
                } else {
                    long end = backend.logEndOffset(topic, partition);
                    if (timestamp == -2L) {
                        pr.offset = backend.logStartOffset(topic, partition);
                    } else if (timestamp == -1L) {
                        pr.offset = end;
                    } else {
                        pr.offset = end;
                    }
                }
                pr.maxNumOffsets = maxNumOffsets;
                tr.partitions.add(pr);
            }
            results.add(tr);
        }
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 2) {
            w.writeInt32(0);
        }
        w.writeInt32(results.size());
        for (TopicOffsetResult tr : results) {
            w.writeString(tr.topic);
            w.writeInt32(tr.partitions.size());
            for (PartOffsetResult pr : tr.partitions) {
                w.writeInt32(pr.partition);
                w.writeInt16(pr.errorCode);
                if (version == 0) {
                    w.writeInt32(pr.errorCode == 0 ? 1 : 0);
                    if (pr.errorCode == 0) {
                        w.writeInt64(pr.offset);
                    }
                } else {
                    w.writeInt64(-1L); // timestamp
                    w.writeInt64(pr.offset);
                }
            }
        }
        return w.toByteArray();
    }

    private static final class TopicOffsetResult {
        final String topic;
        final List<PartOffsetResult> partitions = new ArrayList<>();

        TopicOffsetResult(String topic) {
            this.topic = topic;
        }
    }

    private static final class PartOffsetResult {
        final int partition;
        short errorCode;
        long offset = -1L;
        int maxNumOffsets = 1;

        PartOffsetResult(int partition) {
            this.partition = partition;
        }
    }

    // ==================== FindCoordinator ====================

    private byte[] handleFindCoordinator(short version, KafkaBuffer buf) {
        buf.readString(); // key
        if (version >= 1) {
            buf.readInt8(); // key_type
        }
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0); // throttle
        }
        w.writeInt16(KafkaErrors.NONE);
        if (version >= 1) {
            w.writeString(null); // error_message
        }
        w.writeInt32(config.getBrokerId());
        w.writeString(config.getAdvertisedHost());
        w.writeInt32(config.getAdvertisedPort());
        return w.toByteArray();
    }

    // ==================== Group APIs ====================

    private byte[] handleJoinGroup(short version, KafkaBuffer buf, String clientId, String clientHost) {
        GroupCoordinator.JoinRequest req = new GroupCoordinator.JoinRequest();
        req.groupId = buf.readString();
        req.sessionTimeoutMs = buf.readInt32();
        if (version >= 1) {
            req.rebalanceTimeoutMs = buf.readInt32();
        }
        req.memberId = buf.readString();
        req.protocolType = buf.readString();
        int protoCount = buf.readInt32();
        for (int i = 0; i < protoCount; i++) {
            String name = buf.readString();
            byte[] metadata = buf.readBytes();
            req.protocols.add(new GroupCoordinator.Protocol(name, metadata == null ? new byte[0] : metadata));
        }
        req.clientId = clientId;
        req.clientHost = clientHost;

        GroupCoordinator.JoinResult res = coordinator.joinGroup(req);
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0); // throttle_time_ms (v1+)
        }
        w.writeInt16(res.errorCode);
        w.writeInt32(res.generationId);
        w.writeString(res.protocolName == null ? "" : res.protocolName);
        w.writeString(res.leaderId == null ? "" : res.leaderId);
        w.writeString(res.memberId == null ? "" : res.memberId);
        w.writeInt32(res.members.size());
        for (GroupCoordinator.MemberInfo m : res.members) {
            w.writeString(m.memberId);
            w.writeBytes(m.metadata);
        }
        return w.toByteArray();
    }

    private byte[] handleSyncGroup(short version, KafkaBuffer buf) {
        GroupCoordinator.SyncRequest req = new GroupCoordinator.SyncRequest();
        req.groupId = buf.readString();
        req.generationId = buf.readInt32();
        req.memberId = buf.readString();
        int assignCount = buf.readInt32();
        for (int i = 0; i < assignCount; i++) {
            String memberId = buf.readString();
            byte[] assignment = buf.readBytes();
            req.assignments.put(memberId, assignment == null ? new byte[0] : assignment);
        }
        GroupCoordinator.SyncResult res = coordinator.syncGroup(req);
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0);
        }
        w.writeInt16(res.errorCode);
        w.writeBytes(res.assignment);
        return w.toByteArray();
    }

    private byte[] handleHeartbeat(short version, KafkaBuffer buf) {
        String groupId = buf.readString();
        int generationId = buf.readInt32();
        String memberId = buf.readString();
        short err = coordinator.heartbeat(groupId, memberId, generationId);
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0);
        }
        w.writeInt16(err);
        return w.toByteArray();
    }

    private byte[] handleLeaveGroup(short version, KafkaBuffer buf) {
        String groupId = buf.readString();
        String memberId = buf.readString();
        short err = coordinator.leaveGroup(groupId, memberId);
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0);
        }
        w.writeInt16(err);
        return w.toByteArray();
    }

    private byte[] handleOffsetCommit(short version, KafkaBuffer buf) {
        String groupId = buf.readString();
        if (version >= 1) {
            buf.readInt32(); // generation_id
            buf.readString(); // member_id
        }
        if (version >= 2 && version <= 4) {
            buf.readInt64(); // retention_time_ms
        }
        int topicCount = buf.readInt32();
        List<String[]> outcome = new ArrayList<>();
        for (int t = 0; t < topicCount; t++) {
            String topic = buf.readString();
            int partCount = buf.readInt32();
            for (int p = 0; p < partCount; p++) {
                int partition = buf.readInt32();
                long offset = buf.readInt64();
                if (version >= 1) {
                    buf.readInt64(); // commit_timestamp
                }
                String metadata = buf.readString();
                short err = KafkaErrors.NONE;
                int partitions = backend.partitionCount(topic);
                if (partitions < 0 || partition < 0 || partition >= partitions) {
                    err = KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION;
                } else {
                    backend.commitOffset(groupId, topic, partition, offset, metadata);
                }
                outcome.add(new String[]{topic, String.valueOf(partition), String.valueOf(err)});
            }
        }
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 3) {
            w.writeInt32(0);
        }
        // 以 topic 归组输出
        Map<String, List<String[]>> grouped = new LinkedHashMap<>();
        for (String[] row : outcome) {
            grouped.computeIfAbsent(row[0], k -> new ArrayList<>()).add(row);
        }
        w.writeInt32(grouped.size());
        for (Map.Entry<String, List<String[]>> e : grouped.entrySet()) {
            w.writeString(e.getKey());
            w.writeInt32(e.getValue().size());
            for (String[] row : e.getValue()) {
                w.writeInt32(Integer.parseInt(row[1]));
                w.writeInt16(Short.parseShort(row[2]));
            }
        }
        return w.toByteArray();
    }

    private byte[] handleOffsetFetch(short version, KafkaBuffer buf) {
        String groupId = buf.readString();
        int topicCount = buf.readInt32();
        List<String> topics = new ArrayList<>();
        Map<String, List<Integer>> partitionsByTopic = new LinkedHashMap<>();
        if (topicCount >= 0) {
            for (int t = 0; t < topicCount; t++) {
                String topic = buf.readString();
                topics.add(topic);
                int partCount = buf.readInt32();
                List<Integer> parts = new ArrayList<>();
                for (int p = 0; p < partCount; p++) {
                    parts.add(buf.readInt32());
                }
                partitionsByTopic.put(topic, parts);
            }
        } else {
            topics.addAll(backend.listTopics());
            for (String t : topics) {
                int n = Math.max(0, backend.partitionCount(t));
                List<Integer> parts = new ArrayList<>();
                for (int p = 0; p < n; p++) {
                    parts.add(p);
                }
                partitionsByTopic.put(t, parts);
            }
        }
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 3) {
            w.writeInt32(0);
        }
        w.writeInt32(topics.size());
        for (String topic : topics) {
            Map<Integer, KafkaBackend.OffsetData> offsets = backend.fetchOffsets(groupId, topic);
            List<Integer> parts = partitionsByTopic.get(topic);
            if (parts == null) {
                parts = new ArrayList<>(offsets.keySet());
                Collections.sort(parts);
            }
            w.writeString(topic);
            w.writeInt32(parts.size());
            for (Integer p : parts) {
                KafkaBackend.OffsetData data = offsets.get(p);
                w.writeInt32(p);
                w.writeInt64(data == null ? -1L : data.offset);
                w.writeString(data == null ? null : data.metadata);
                w.writeInt16(KafkaErrors.NONE);
            }
        }
        if (version >= 2) {
            w.writeInt16(KafkaErrors.NONE);
        }
        return w.toByteArray();
    }

    // ==================== Admin APIs ====================

    private byte[] handleCreateTopics(short version, KafkaBuffer buf) {
        int topicCount = buf.readInt32();
        List<String> names = new ArrayList<>();
        List<Integer> partitionCounts = new ArrayList<>();
        for (int t = 0; t < topicCount; t++) {
            String name = buf.readString();
            int numPartitions = buf.readInt32();
            buf.readInt16(); // replication_factor
            int replicaAssignCount = buf.readInt32();
            for (int i = 0; i < replicaAssignCount; i++) {
                buf.readInt32(); // partition_index
                int replicas = buf.readInt32();
                for (int r = 0; r < replicas; r++) {
                    buf.readInt32();
                }
            }
            int configCount = buf.readInt32();
            for (int i = 0; i < configCount; i++) {
                buf.readString();
                buf.readString();
            }
            names.add(name);
            partitionCounts.add(numPartitions);
        }
        buf.readInt32(); // timeout_ms
        boolean validateOnly = false;
        if (version >= 1 && buf.remaining() > 0) {
            validateOnly = buf.readBoolean();
        }
        List<short[]> results = new ArrayList<>();
        List<String> messages = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            String name = names.get(i);
            short err;
            String msg = null;
            if (name == null || name.isEmpty()) {
                err = KafkaErrors.INVALID_TOPIC_EXCEPTION;
                msg = "Invalid topic name";
            } else if (backend.partitionCount(name) >= 0) {
                err = KafkaErrors.TOPIC_ALREADY_EXISTS;
                msg = "Topic '" + name + "' already exists.";
            } else {
                int partitions = partitionCounts.get(i) > 0 ? partitionCounts.get(i) : config.getDefaultPartitions();
                boolean ok = validateOnly || backend.createTopic(name, partitions);
                err = ok ? KafkaErrors.NONE : KafkaErrors.INVALID_TOPIC_EXCEPTION;
                if (!ok) {
                    msg = "Failed to create topic " + name;
                }
            }
            results.add(new short[]{err});
            messages.add(msg);
        }
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 2) {
            w.writeInt32(0);
        }
        w.writeInt32(names.size());
        for (int i = 0; i < names.size(); i++) {
            w.writeString(names.get(i));
            w.writeInt16(results.get(i)[0]);
            if (version >= 1) {
                w.writeString(messages.get(i));
            }
        }
        return w.toByteArray();
    }

    private byte[] handleDeleteTopics(short version, KafkaBuffer buf) {
        int n = buf.readInt32();
        List<String> names = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            names.add(buf.readString());
        }
        buf.readInt32(); // timeout_ms
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0);
        }
        w.writeInt32(names.size());
        for (String name : names) {
            boolean ok = backend.deleteTopic(name);
            w.writeString(name);
            w.writeInt16(ok ? KafkaErrors.NONE : KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION);
        }
        return w.toByteArray();
    }

    private byte[] handleInitProducerId(short version, KafkaBuffer buf) {
        buf.readString(); // transactional_id
        buf.readInt32(); // transaction_timeout_ms
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        w.writeInt32(0);
        w.writeInt16(KafkaErrors.NONE);
        w.writeInt64(producerIdSeq.getAndIncrement());
        w.writeInt16(0); // producer_epoch
        return w.toByteArray();
    }

    private byte[] handleDescribeGroups(short version, KafkaBuffer buf) {
        int n = buf.readInt32();
        List<String> names = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            names.add(buf.readString());
        }
        List<GroupCoordinator.GroupDescription> descriptions = coordinator.describeGroups(names);
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0);
        }
        w.writeInt32(descriptions.size());
        for (GroupCoordinator.GroupDescription d : descriptions) {
            w.writeInt16(KafkaErrors.NONE);
            w.writeString(d.groupId);
            w.writeString(d.state);
            w.writeString(d.protocolType);
            w.writeString(d.protocolName == null ? "" : d.protocolName);
            w.writeInt32(d.members.size());
            for (GroupCoordinator.MemberDescription m : d.members) {
                w.writeString(m.memberId);
                w.writeString(m.clientId == null ? "" : m.clientId);
                w.writeString(m.clientHost == null ? "" : m.clientHost);
                w.writeBytes(m.metadata);
                w.writeBytes(m.assignment);
            }
        }
        return w.toByteArray();
    }

    private byte[] handleListGroups(short version, KafkaBuffer buf) {
        List<GroupCoordinator.GroupListing> listings = coordinator.listGroups();
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        if (version >= 1) {
            w.writeInt32(0);
        }
        w.writeInt16(KafkaErrors.NONE);
        w.writeInt32(listings.size());
        for (GroupCoordinator.GroupListing l : listings) {
            w.writeString(l.groupId);
            w.writeString(l.protocolType);
        }
        return w.toByteArray();
    }
}
