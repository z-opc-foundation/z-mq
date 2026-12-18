package com.zifang.z.mq.spring.kafka;

import com.zifang.z.mq.kafka.KafkaBackend;
import com.zifang.z.mq.kafka.KafkaRecord;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Topic 映射装饰器：把 Kafka 侧 Topic 名转换成 z-mq 侧真实 Topic 名.
 * <p>
 * 规则：显式 {@code topicMapping} 优先，其次加 {@code topicPrefix}，否则原样透传。
 * {@link #listTopics()} 做反向转换，使 Kafka 客户端只看到映射后的命名空间。
 */
public class TopicMappingKafkaBackend implements KafkaBackend, AutoCloseable {

    private final KafkaBackend delegate;
    private final Map<String, String> mapping;
    private final String prefix;

    public TopicMappingKafkaBackend(KafkaBackend delegate, Map<String, String> mapping, String prefix) {
        this.delegate = delegate;
        this.mapping = mapping == null ? new LinkedHashMap<>() : new LinkedHashMap<>(mapping);
        this.prefix = prefix == null ? "" : prefix;
    }

    public KafkaBackend getDelegate() {
        return delegate;
    }

    String toZmqTopic(String kafkaTopic) {
        if (kafkaTopic == null) {
            return null;
        }
        String explicit = mapping.get(kafkaTopic);
        if (explicit != null && !explicit.isEmpty()) {
            return explicit;
        }
        if (!prefix.isEmpty()) {
            return prefix + kafkaTopic;
        }
        return kafkaTopic;
    }

    @Override
    public List<String> listTopics() {
        List<String> result = new ArrayList<>();
        for (String zmqTopic : delegate.listTopics()) {
            String kafkaName = reverse(zmqTopic);
            if (kafkaName != null && !kafkaName.isEmpty() && !result.contains(kafkaName)) {
                result.add(kafkaName);
            }
        }
        return result;
    }

    private String reverse(String zmqTopic) {
        for (Map.Entry<String, String> e : mapping.entrySet()) {
            if (e.getValue() != null && e.getValue().equals(zmqTopic)) {
                return e.getKey();
            }
        }
        if (!prefix.isEmpty()) {
            if (zmqTopic != null && zmqTopic.startsWith(prefix) && zmqTopic.length() > prefix.length()) {
                return zmqTopic.substring(prefix.length());
            }
            return null;
        }
        // 没有前缀且不是显式映射值时，原样可见
        return zmqTopic;
    }

    @Override
    public int partitionCount(String topic) {
        return delegate.partitionCount(toZmqTopic(topic));
    }

    @Override
    public boolean createTopic(String topic, int partitions) {
        return delegate.createTopic(toZmqTopic(topic), partitions);
    }

    @Override
    public boolean deleteTopic(String topic) {
        return delegate.deleteTopic(toZmqTopic(topic));
    }

    @Override
    public AppendResult append(String topic, int partition, List<KafkaRecord> records) {
        return delegate.append(toZmqTopic(topic), partition, records);
    }

    @Override
    public FetchResult fetch(String topic, int partition, long fetchOffset, int maxRecords) {
        return delegate.fetch(toZmqTopic(topic), partition, fetchOffset, maxRecords);
    }

    @Override
    public long logEndOffset(String topic, int partition) {
        return delegate.logEndOffset(toZmqTopic(topic), partition);
    }

    @Override
    public long logStartOffset(String topic, int partition) {
        return delegate.logStartOffset(toZmqTopic(topic), partition);
    }

    @Override
    public void commitOffset(String group, String topic, int partition, long offset, String metadata) {
        delegate.commitOffset(group, toZmqTopic(topic), partition, offset, metadata);
    }

    @Override
    public Map<Integer, OffsetData> fetchOffsets(String group, String topic) {
        return delegate.fetchOffsets(group, toZmqTopic(topic));
    }

    @Override
    public void close() throws Exception {
        if (delegate instanceof AutoCloseable) {
            ((AutoCloseable) delegate).close();
        }
    }
}
