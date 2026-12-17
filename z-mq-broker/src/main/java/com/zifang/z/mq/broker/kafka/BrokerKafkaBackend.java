package com.zifang.z.mq.broker.kafka;

import com.zifang.z.mq.broker.BrokerController;
import com.zifang.z.mq.common.TopicConfig;
import com.zifang.z.mq.common.message.MessageExt;
import com.zifang.z.mq.kafka.KafkaBackend;
import com.zifang.z.mq.kafka.KafkaErrors;
import com.zifang.z.mq.kafka.KafkaRecord;
import com.zifang.z.mq.store.MessageExtBrokerInner;
import com.zifang.z.mq.store.PutMessageResult;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * Kafka 协议后端桥：把 Kafka 语义映射到 z-mq 自己的存储与元数据.
 * <ul>
 *   <li>topic/partition → z-mq topic / queueId（分区数取 TopicConfig.writeQueueNums）</li>
 *   <li>offset → z-mq queueOffset（顺序追加、单调递增）</li>
 *   <li>key / headers / timestamp 折叠进 z-mq 消息属性（{@code kafka.*} 前缀，byte[] 用 Base64）</li>
 *   <li>消费位点 → {@code ConsumerOffsetManager}</li>
 * </ul>
 */
public class BrokerKafkaBackend implements KafkaBackend {

    private static final Logger log = LogManager.getLogger(BrokerKafkaBackend.class);

    public static final String PROP_KAFKA_KEY = "kafka.key";
    public static final String PROP_KAFKA_TIMESTAMP = "kafka.timestamp";
    public static final String PROP_KAFKA_TIMESTAMP_TYPE = "kafka.timestamp.type";
    public static final String PROP_KAFKA_HEADER_PREFIX = "kafka.h.";

    private final BrokerController controller;

    public BrokerKafkaBackend(BrokerController controller) {
        this.controller = controller;
    }

    @Override
    public List<String> listTopics() {
        if (controller.getTopicConfigManager() == null) {
            return Collections.emptyList();
        }
        return new ArrayList<>(new TreeMap<>(controller.getTopicConfigManager().getAllTopicConfigs()).keySet());
    }

    @Override
    public int partitionCount(String topic) {
        TopicConfig cfg = controller.getTopicConfigManager() == null
                ? null : controller.getTopicConfigManager().selectTopicConfig(topic);
        if (cfg == null) {
            return -1;
        }
        int n = cfg.getWriteQueueNums() > 0 ? cfg.getWriteQueueNums() : cfg.getReadQueueNums();
        return Math.max(n, 0);
    }

    @Override
    public boolean createTopic(String topic, int partitions) {
        if (topic == null || topic.isEmpty() || controller.getTopicConfigManager() == null) {
            return false;
        }
        if (controller.getTopicConfigManager().selectTopicConfig(topic) != null) {
            return false;
        }
        int n = Math.max(1, partitions);
        TopicConfig cfg = new TopicConfig(topic, n, n, TopicConfig.PERM_READ_WRITE);
        controller.getTopicConfigManager().putTopicConfig(cfg);
        controller.reRegisterToNameServer();
        log.info("Kafka auto-created z-mq topic {} with {} partition(s)", topic, n);
        return true;
    }

    @Override
    public boolean deleteTopic(String topic) {
        if (topic == null || controller.getTopicConfigManager() == null) {
            return false;
        }
        TopicConfig removed = controller.getTopicConfigManager().deleteTopicConfig(topic);
        if (removed != null) {
            controller.reRegisterToNameServer();
            return true;
        }
        return false;
    }

    @Override
    public AppendResult append(String topic, int partition, List<KafkaRecord> records) {
        int partitions = partitionCount(topic);
        if (partitions < 0 || partition < 0 || partition >= partitions) {
            return AppendResult.error(KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION,
                    "Unknown topic or partition: " + topic + "-" + partition);
        }
        if (records == null || records.isEmpty()) {
            return AppendResult.ok(controller.getCommitLog().getQueueIndex().getMaxOffset(topic, partition), new long[0]);
        }
        long[] offsets = new long[records.size()];
        long base = -1L;
        for (int i = 0; i < records.size(); i++) {
            KafkaRecord r = records.get(i);
            MessageExtBrokerInner msg = toBrokerInner(topic, partition, r);
            PutMessageResult result = controller.getCommitLog().putMessage(msg);
            if (result == null || !result.isOk()) {
                return AppendResult.error(KafkaErrors.MESSAGE_TOO_LARGE,
                        "z-mq store rejected message for " + topic + "-" + partition
                                + (result == null ? "" : ": " + result.getPutMessageStatus()));
            }
            long off = msg.getQueueOffset();
            offsets[i] = off;
            if (base < 0) {
                base = off;
            }
        }
        return AppendResult.ok(base, offsets);
    }

    private MessageExtBrokerInner toBrokerInner(String topic, int partition, KafkaRecord r) {
        long ts = r.getTimestamp() > 0 ? r.getTimestamp() : System.currentTimeMillis();
        MessageExtBrokerInner msg = new MessageExtBrokerInner();
        msg.setTopic(topic);
        msg.setQueueId(partition);
        msg.setBody(r.getValue() == null ? new byte[0] : r.getValue());
        msg.setMsgId(topic + "-" + partition + "-" + UUID.randomUUID().toString().replace("-", "").substring(0, 16));
        msg.setBornTimestamp(ts);
        msg.setFlag(0);
        msg.setSysFlag(0);
        msg.setStoreHost(hostAddress(controller.getBrokerConfig().getBrokerIp1(),
                controller.getBrokerConfig().getListenPort()));
        msg.setBornHost(InetSocketAddress.createUnresolved("kafka-client", 0));
        Map<String, String> props = new HashMap<>();
        if (r.getKey() != null) {
            props.put(PROP_KAFKA_KEY, Base64.getEncoder().encodeToString(r.getKey()));
        }
        props.put(PROP_KAFKA_TIMESTAMP, String.valueOf(ts));
        props.put(PROP_KAFKA_TIMESTAMP_TYPE, r.isTimestampType() ? "LogAppendTime" : "CreateTime");
        if (r.getHeaders() != null) {
            for (Map.Entry<String, byte[]> h : r.getHeaders().entrySet()) {
                if (h.getKey() == null) {
                    continue;
                }
                byte[] v = h.getValue();
                props.put(PROP_KAFKA_HEADER_PREFIX + h.getKey(),
                        v == null ? "" : Base64.getEncoder().encodeToString(v));
            }
        }
        msg.setProperties(props);
        return msg;
    }

    private static InetSocketAddress hostAddress(String host, int port) {
        String h = host == null || host.isEmpty() ? "localhost" : host;
        return InetSocketAddress.createUnresolved(h, port);
    }

    @Override
    public FetchResult fetch(String topic, int partition, long fetchOffset, int maxRecords) {
        int partitions = partitionCount(topic);
        if (partitions < 0 || partition < 0 || partition >= partitions) {
            return FetchResult.error(KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION, 0L);
        }
        long end = controller.getCommitLog().getQueueIndex().getMaxOffset(topic, partition);
        if (fetchOffset < 0 || fetchOffset > end) {
            return FetchResult.error(KafkaErrors.OFFSET_OUT_OF_RANGE, end);
        }
        List<MessageExt> messages = controller.getCommitLog().pullMessage(topic, partition, fetchOffset, maxRecords);
        List<KafkaRecord> records = new ArrayList<>(messages.size());
        for (MessageExt msg : messages) {
            records.add(toKafkaRecord(msg));
        }
        return FetchResult.ok(records, end, 0L);
    }

    private KafkaRecord toKafkaRecord(MessageExt msg) {
        KafkaRecord r = new KafkaRecord();
        r.setOffset(msg.getQueueOffset());
        r.setValue(msg.getBody());
        Map<String, String> props = msg.getProperties();
        if (props != null) {
            String keyB64 = props.get(PROP_KAFKA_KEY);
            if (keyB64 != null) {
                try {
                    r.setKey(Base64.getDecoder().decode(keyB64));
                } catch (IllegalArgumentException ignore) {
                    r.setKey(keyB64.getBytes(StandardCharsets.UTF_8));
                }
            }
            long ts = msg.getStoreTimestamp() > 0 ? msg.getStoreTimestamp() : msg.getBornTimestamp();
            String tsProp = props.get(PROP_KAFKA_TIMESTAMP);
            if (tsProp != null) {
                try {
                    ts = Long.parseLong(tsProp);
                } catch (NumberFormatException ignore) {
                    // keep store timestamp
                }
            }
            r.setTimestamp(ts);
            r.setTimestampType("LogAppendTime".equals(props.get(PROP_KAFKA_TIMESTAMP_TYPE)));
            Map<String, byte[]> headers = new LinkedHashMap<>();
            for (Map.Entry<String, String> e : props.entrySet()) {
                if (e.getKey() != null && e.getKey().startsWith(PROP_KAFKA_HEADER_PREFIX)) {
                    String name = e.getKey().substring(PROP_KAFKA_HEADER_PREFIX.length());
                    byte[] value = null;
                    if (e.getValue() != null && !e.getValue().isEmpty()) {
                        try {
                            value = Base64.getDecoder().decode(e.getValue());
                        } catch (IllegalArgumentException ignore) {
                            value = e.getValue().getBytes(StandardCharsets.UTF_8);
                        }
                    }
                    headers.put(name, value);
                }
            }
            r.setHeaders(headers);
        } else {
            r.setTimestamp(msg.getStoreTimestamp() > 0 ? msg.getStoreTimestamp() : msg.getBornTimestamp());
        }
        return r;
    }

    @Override
    public long logEndOffset(String topic, int partition) {
        if (partitionCount(topic) < 0) {
            return 0L;
        }
        return controller.getCommitLog().getQueueIndex().getMaxOffset(topic, partition);
    }

    @Override
    public long logStartOffset(String topic, int partition) {
        return 0L;
    }

    @Override
    public void commitOffset(String group, String topic, int partition, long offset, String metadata) {
        if (controller.getConsumerOffsetManager() != null) {
            controller.getConsumerOffsetManager().commitOffset(topic, partition, group, offset);
        }
    }

    @Override
    public Map<Integer, OffsetData> fetchOffsets(String group, String topic) {
        if (controller.getConsumerOffsetManager() == null) {
            return Collections.emptyMap();
        }
        Map<String, Long> byQueue = controller.getConsumerOffsetManager().queryOffsetByGroup(topic, group);
        if (byQueue == null || byQueue.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<Integer, OffsetData> out = new HashMap<>();
        for (Map.Entry<String, Long> e : byQueue.entrySet()) {
            try {
                out.put(Integer.parseInt(e.getKey()), new OffsetData(e.getValue(), null));
            } catch (NumberFormatException ignore) {
                // skip malformed queue id
            }
        }
        return out;
    }
}
