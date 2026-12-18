package com.zifang.z.mq.spring.kafka;

import com.zifang.z.mq.client.AdminRequests;
import com.zifang.z.mq.client.MQClientInstance;
import com.zifang.z.mq.client.consumer.ConsumerOffsetRequests;
import com.zifang.z.mq.common.QueueData;
import com.zifang.z.mq.common.TopicRouteData;
import com.zifang.z.mq.common.message.MessageExt;
import com.zifang.z.mq.common.protocol.PullResultPayload;
import com.zifang.z.mq.common.protocol.SendResult;
import com.zifang.z.mq.common.protocol.SendStatus;
import com.zifang.z.mq.common.util.JsonCodec;
import com.zifang.z.mq.kafka.KafkaBackend;
import com.zifang.z.mq.kafka.KafkaErrors;
import com.zifang.z.mq.kafka.KafkaRecord;
import com.zifang.z.mq.remoting.netty.NettyClientConfig;
import com.zifang.z.mq.remoting.netty.RemotingSysResponseCode;
import com.zifang.z.mq.remoting.protocol.RemotingCommand;
import com.zifang.z.mq.remoting.protocol.RequestCode;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * 基于 z-mq 客户端协议的远程 Kafka 后端.
 * <p>
 * 用于业务应用只依赖 starter（client）而没有把 Broker 嵌进同一进程的场景：
 * Topic 元数据走 NameServer，发送/拉取/位点读写走 Broker 的 z-mq 原生协议，
 * 与 Kafka 协议网关 {@code KafkaServer} 一起在同一进程里提供 Kafka 兼容入口。
 */
public class ClientKafkaBackend implements KafkaBackend, AutoCloseable {

    private static final Logger log = LogManager.getLogger(ClientKafkaBackend.class);

    public static final String PROP_KAFKA_KEY = "kafka.key";
    public static final String PROP_KAFKA_TIMESTAMP = "kafka.timestamp";
    public static final String PROP_KAFKA_TIMESTAMP_TYPE = "kafka.timestamp.type";
    public static final String PROP_KAFKA_HEADER_PREFIX = "kafka.h.";

    private static final long RPC_TIMEOUT_MILLIS = 5000L;

    private final MQClientInstance client;
    private final String namesrvAddr;

    public ClientKafkaBackend(String namesrvAddr, String clientId) {
        if (namesrvAddr == null || namesrvAddr.trim().isEmpty()) {
            throw new IllegalArgumentException("Kafka client backend requires namesrvAddr");
        }
        this.namesrvAddr = namesrvAddr.trim();
        this.client = new MQClientInstance(clientId, this.namesrvAddr, new NettyClientConfig());
        this.client.start();
    }

    public String getNamesrvAddr() {
        return namesrvAddr;
    }

    public MQClientInstance getClient() {
        return client;
    }

    @Override
    public List<String> listTopics() {
        return AdminRequests.listTopics(client, namesrvAddr);
    }

    @Override
    public int partitionCount(String topic) {
        TopicRouteData route = AdminRequests.getRoute(client, topic);
        if (route == null) {
            return -1;
        }
        List<QueueData> queues = route.getQueueDatas();
        if (queues == null || queues.isEmpty()) {
            return 0;
        }
        int total = 0;
        for (QueueData q : queues) {
            total += q.getWriteQueueNums() > 0 ? q.getWriteQueueNums() : q.getReadQueueNums();
        }
        return Math.max(total, 0);
    }

    @Override
    public boolean createTopic(String topic, int partitions) {
        return AdminRequests.createTopic(client, namesrvAddr, topic, partitions);
    }

    @Override
    public boolean deleteTopic(String topic) {
        return AdminRequests.deleteTopic(client, namesrvAddr, topic);
    }

    @Override
    public AppendResult append(String topic, int partition, List<KafkaRecord> records) {
        int partitions = partitionCount(topic);
        if (partitions < 0 || partition < 0 || partition >= partitions) {
            return AppendResult.error(KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION,
                    "Unknown topic or partition: " + topic + "-" + partition);
        }
        if (records == null || records.isEmpty()) {
            return AppendResult.ok(logEndOffset(topic, partition), new long[0]);
        }
        String brokerAddr = masterBrokerAddr(topic);
        if (brokerAddr == null) {
            return AppendResult.error(KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION,
                    "No route for topic: " + topic);
        }
        long[] offsets = new long[records.size()];
        long base = -1L;
        for (int i = 0; i < records.size(); i++) {
            KafkaRecord r = records.get(i);
            try {
                RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.SEND_MESSAGE);
                request.addExtField("topic", topic);
                request.addExtField("queueId", String.valueOf(partition));
                request.setBody(JsonCodec.encode(toMessageExt(topic, partition, r)));
                RemotingCommand response = client.invokeSync(brokerAddr, request, RPC_TIMEOUT_MILLIS);
                if (response == null || response.getCode() != RemotingSysResponseCode.SUCCESS
                        || response.getBody() == null) {
                    return AppendResult.error(KafkaErrors.MESSAGE_TOO_LARGE,
                            "z-mq send failed for " + topic + "-" + partition
                                    + (response == null ? "" : ": code=" + response.getCode() + " " + response.getRemark()));
                }
                SendResult sr = JsonCodec.decode(response.getBody(), SendResult.class);
                if (sr == null || (sr.getSendStatus() != SendStatus.SEND_OK
                        && sr.getSendStatus() != SendStatus.FLUSH_DISK_TIMEOUT)) {
                    return AppendResult.error(KafkaErrors.MESSAGE_TOO_LARGE,
                            "z-mq send rejected for " + topic + "-" + partition
                                    + (sr == null ? "" : ": " + sr.getSendStatus() + " " + sr.getErrorMsg()));
                }
                long off = sr.getQueueOffset();
                offsets[i] = off;
                if (base < 0) {
                    base = off;
                }
            } catch (Exception e) {
                log.warn("Kafka client backend append failed: topic={} partition={} error={}",
                        topic, partition, e.getMessage());
                return AppendResult.error(KafkaErrors.MESSAGE_TOO_LARGE,
                        "z-mq send failed: " + e.getMessage());
            }
        }
        return AppendResult.ok(base, offsets);
    }

    private MessageExt toMessageExt(String topic, int partition, KafkaRecord r) {
        long ts = r.getTimestamp() > 0 ? r.getTimestamp() : System.currentTimeMillis();
        MessageExt msg = new MessageExt();
        msg.setTopic(topic);
        msg.setQueueId(partition);
        msg.setBody(r.getValue() == null ? new byte[0] : r.getValue());
        msg.setMsgId(topic + "-" + partition + "-"
                + UUID.randomUUID().toString().replace("-", "").substring(0, 16));
        msg.setBornTimestamp(ts);
        msg.setFlag(0);
        msg.setSysFlag(0);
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

    @Override
    public FetchResult fetch(String topic, int partition, long fetchOffset, int maxRecords) {
        int partitions = partitionCount(topic);
        if (partitions < 0 || partition < 0 || partition >= partitions) {
            return FetchResult.error(KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION, 0L);
        }
        PullResultPayload payload = pull(topic, partition, fetchOffset, maxRecords);
        if (payload == null) {
            return FetchResult.error(KafkaErrors.UNKNOWN_TOPIC_OR_PARTITION, 0L);
        }
        long end = payload.getMaxOffset();
        if (fetchOffset < 0 || fetchOffset > end) {
            return FetchResult.error(KafkaErrors.OFFSET_OUT_OF_RANGE, end);
        }
        List<MessageExt> messages = payload.getMessages() == null
                ? Collections.emptyList() : payload.getMessages();
        List<KafkaRecord> records = new ArrayList<>(messages.size());
        for (MessageExt msg : messages) {
            records.add(toKafkaRecord(msg));
        }
        return FetchResult.ok(records, end, 0L);
    }

    private PullResultPayload pull(String topic, int partition, long fetchOffset, int maxRecords) {
        String brokerAddr = masterBrokerAddr(topic);
        if (brokerAddr == null) {
            return null;
        }
        try {
            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.PULL_MESSAGE);
            request.addExtField("topic", topic);
            request.addExtField("queueId", String.valueOf(partition));
            request.addExtField("offset", String.valueOf(fetchOffset));
            request.addExtField("maxNum", String.valueOf(maxRecords));
            request.addExtField("suspendTimeoutMillis", "0");
            RemotingCommand response = client.invokeSync(brokerAddr, request, RPC_TIMEOUT_MILLIS);
            if (response == null || response.getCode() != RemotingSysResponseCode.SUCCESS
                    || response.getBody() == null || response.getBody().length == 0) {
                return null;
            }
            return JsonCodec.decode(response.getBody(), PullResultPayload.class);
        } catch (Exception e) {
            log.warn("Kafka client backend pull failed: topic={} partition={} offset={} error={}",
                    topic, partition, fetchOffset, e.getMessage());
            return null;
        }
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
                    // keep timestamp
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
        PullResultPayload payload = pull(topic, partition, 0L, 0);
        return payload == null ? 0L : payload.getMaxOffset();
    }

    @Override
    public long logStartOffset(String topic, int partition) {
        return 0L;
    }

    @Override
    public void commitOffset(String group, String topic, int partition, long offset, String metadata) {
        String brokerAddr = masterBrokerAddr(topic);
        if (brokerAddr == null) {
            log.warn("Kafka client backend cannot commit offset without route: topic={} group={}", topic, group);
            return;
        }
        try {
            ConsumerOffsetRequests.sendOffsetCommit(client, brokerAddr, topic, partition, group, offset);
        } catch (Exception e) {
            log.warn("Kafka client backend commit offset failed: topic={} partition={} group={} error={}",
                    topic, partition, group, e.getMessage());
        }
    }

    @Override
    public Map<Integer, OffsetData> fetchOffsets(String group, String topic) {
        String brokerAddr = masterBrokerAddr(topic);
        if (brokerAddr == null) {
            return Collections.emptyMap();
        }
        try {
            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.QUERY_CONSUMER_OFFSET);
            request.addExtField("topic", topic);
            request.addExtField(ConsumerOffsetRequests.EXT_CONSUMER_GROUP, group);
            RemotingCommand response = client.invokeSync(brokerAddr, request, RPC_TIMEOUT_MILLIS);
            if (response == null || response.getCode() != RemotingSysResponseCode.SUCCESS) {
                return Collections.emptyMap();
            }
            Map<String, String> ext = response.getExtFields();
            if (ext == null || ext.isEmpty()) {
                return Collections.emptyMap();
            }
            Map<Integer, OffsetData> out = new HashMap<>();
            for (Map.Entry<String, String> e : ext.entrySet()) {
                if (e.getKey() == null || !e.getKey().startsWith("offset.") || e.getValue() == null) {
                    continue;
                }
                try {
                    int queueId = Integer.parseInt(e.getKey().substring("offset.".length()));
                    long offset = Long.parseLong(e.getValue());
                    out.put(queueId, new OffsetData(offset, null));
                } catch (NumberFormatException ignore) {
                    // skip malformed entry
                }
            }
            return out;
        } catch (Exception e) {
            log.warn("Kafka client backend query offsets failed: topic={} group={} error={}",
                    topic, group, e.getMessage());
            return Collections.emptyMap();
        }
    }

    private String masterBrokerAddr(String topic) {
        TopicRouteData route = AdminRequests.getRoute(client, topic);
        return AdminRequests.selectMasterBrokerAddr(route);
    }

    @Override
    public void close() {
        try {
            client.shutdown();
        } catch (Exception e) {
            log.warn("Kafka client backend shutdown failed: {}", e.getMessage());
        }
    }
}
