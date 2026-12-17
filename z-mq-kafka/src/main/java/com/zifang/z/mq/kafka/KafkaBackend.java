package com.zifang.z.mq.kafka;

import java.util.List;
import java.util.Map;

/**
 * Kafka 协议网关与 z-mq 存储/元数据之间的后端 SPI.
 * <p>
 * 网关只负责协议编解码、组协调，真正的消息写入、拉取、位点持久化、Topic 配置都经这个接口
 * 落到 z-mq 既有组件（CommitLog / TopicConfigManager / ConsumerOffsetManager），
 * 这样 z-mq-kafka 不反向依赖 broker。
 */
public interface KafkaBackend {

    /** 列出全部 Topic 名称。 */
    List<String> listTopics();

    /** 查询 Topic 分区数；不存在返回 -1。 */
    int partitionCount(String topic);

    /** 创建 Topic，已存在返回 false。 */
    boolean createTopic(String topic, int partitions);

    /** 删除 Topic；不存在/失败返回 false。 */
    boolean deleteTopic(String topic);

    /**
     * 追加一批记录到 topic 的指定分区.
     *
     * @return 写入结果（baseOffset 为第一条记录的 offset，errorCode 非 0 表示失败）
     */
    AppendResult append(String topic, int partition, List<KafkaRecord> records);

    /**
     * 从指定 offset 拉取记录（不阻塞）.
     */
    FetchResult fetch(String topic, int partition, long fetchOffset, int maxRecords);

    /** 分区 log end offset（下一条将分配的 offset）。 */
    long logEndOffset(String topic, int partition);

    /** 分区 log start offset（当前恒为 0）。 */
    long logStartOffset(String topic, int partition);

    /** 提交消费组位点。 */
    void commitOffset(String group, String topic, int partition, long offset, String metadata);

    /**
     * 查询消费组位点.
     *
     * @return partition → [offset, metadata]，无记录为空 Map
     */
    Map<Integer, OffsetData> fetchOffsets(String group, String topic);

    final class AppendResult {
        public final short errorCode;
        public final long baseOffset;
        public final String errorMessage;
        /** 每条记录写入后的 offset（用于 batch 内部 offset 校验），长度与输入记录数一致或为空。 */
        public final long[] offsets;

        public AppendResult(short errorCode, long baseOffset, long[] offsets, String errorMessage) {
            this.errorCode = errorCode;
            this.baseOffset = baseOffset;
            this.offsets = offsets;
            this.errorMessage = errorMessage;
        }

        public static AppendResult ok(long baseOffset, long[] offsets) {
            return new AppendResult(KafkaErrors.NONE, baseOffset, offsets, null);
        }

        public static AppendResult error(short code, String message) {
            return new AppendResult(code, -1L, new long[0], message);
        }
    }

    final class FetchResult {
        public final short errorCode;
        public final List<KafkaRecord> records;
        public final long highWatermark;
        public final long logStartOffset;

        public FetchResult(short errorCode, List<KafkaRecord> records, long highWatermark, long logStartOffset) {
            this.errorCode = errorCode;
            this.records = records;
            this.highWatermark = highWatermark;
            this.logStartOffset = logStartOffset;
        }

        public static FetchResult ok(List<KafkaRecord> records, long highWatermark, long logStartOffset) {
            return new FetchResult(KafkaErrors.NONE, records, highWatermark, logStartOffset);
        }

        public static FetchResult error(short code, long highWatermark) {
            return new FetchResult(code, java.util.Collections.emptyList(), highWatermark, 0L);
        }
    }

    final class OffsetData {
        public final long offset;
        public final String metadata;

        public OffsetData(long offset, String metadata) {
            this.offset = offset;
            this.metadata = metadata;
        }
    }
}
