package com.zifang.z.mq.spring.kafka;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Kafka 兼容网关配置属性（前缀 {@code zmq.kafka}）.
 * <p>
 * 默认关闭（{@code enabled=false}），显式开启后才会启动 Kafka 线协议网关，
 * 因此不影响既有只使用 z-mq 原生协议的 Spring Boot 应用。
 * <p>
 * 示例：
 * <pre>
 * zmq:
 *   kafka:
 *     enabled: true
 *     host: 0.0.0.0
 *     port: 9092
 *     advertised-host: kafka.example.com
 *     backend: auto            # auto | broker | client | provided
 *     namesrv-addr: 127.0.0.1:9876
 *     topic-prefix: "kafka-"
 *     topic-mapping:
 *       orders: z-mq-orders
 * </pre>
 */
@ConfigurationProperties(prefix = "zmq.kafka")
public class ZmqKafkaProperties {

    /** 是否启用 Kafka 兼容网关，默认关闭. */
    private boolean enabled = false;

    /** Kafka 网关监听地址. */
    private String host = "0.0.0.0";

    /** Kafka 网关监听端口；0 表示绑定随机空闲端口（启动后回填实际端口）. */
    private int port = 9092;

    /** Metadata / FindCoordinator 返回给客户端的 host. */
    private String advertisedHost = "localhost";

    /** Metadata / FindCoordinator 返回给客户端的端口；<=0 表示与监听端口一致. */
    private int advertisedPort = -1;

    /** Kafka 协议里返回的 brokerId. */
    private int brokerId = 0;

    /** Kafka Metadata 返回的 clusterId. */
    private String clusterId = "z-mq-cluster";

    /** Metadata / Produce 遇到不存在的 Topic 时是否自动创建. */
    private boolean autoCreateTopics = true;

    /** 自动创建 Topic 时的默认分区数. */
    private int defaultPartitions = 4;

    /** 单次 Fetch 最多返回记录数. */
    private int maxFetchRecords = 500;

    /** 消费组 JoinGroup 最长等待时间（毫秒）. */
    private long groupJoinWaitMs = 10_000L;

    /** 后端解析方式：auto 优先复用 BrokerController，其次连接 NameServer/Broker；broker 仅复用本进程 Broker；client 远程连接；provided 使用用户自定义 KafkaBackend. */
    private BackendMode backend = BackendMode.AUTO;

    /** 远程后端使用的 NameServer 地址；为空时回退到 {@code zmq.namesrv-addr}. */
    private String namesrvAddr = "";

    /** Kafka Topic 到 z-mq Topic 的前缀映射（例如 kafka-orders -> kafka-orders 加前缀）. */
    private String topicPrefix = "";

    /** Kafka Topic 到 z-mq Topic 的显式映射表（key=Kafka Topic，value=z-mq Topic）. */
    private Map<String, String> topicMapping = new LinkedHashMap<>();

    /** 当 Spring 容器里存在已启用 Kafka 网关的 BrokerController 时，是否复用它的 KafkaServer（避免端口冲突/重复启动）. */
    private boolean reuseBrokerServer = true;

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public String getHost() {
        return host;
    }

    public void setHost(String host) {
        this.host = host;
    }

    public int getPort() {
        return port;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public String getAdvertisedHost() {
        return advertisedHost;
    }

    public void setAdvertisedHost(String advertisedHost) {
        this.advertisedHost = advertisedHost;
    }

    public int getAdvertisedPort() {
        return advertisedPort;
    }

    public void setAdvertisedPort(int advertisedPort) {
        this.advertisedPort = advertisedPort;
    }

    public int getBrokerId() {
        return brokerId;
    }

    public void setBrokerId(int brokerId) {
        this.brokerId = brokerId;
    }

    public String getClusterId() {
        return clusterId;
    }

    public void setClusterId(String clusterId) {
        this.clusterId = clusterId;
    }

    public boolean isAutoCreateTopics() {
        return autoCreateTopics;
    }

    public void setAutoCreateTopics(boolean autoCreateTopics) {
        this.autoCreateTopics = autoCreateTopics;
    }

    public int getDefaultPartitions() {
        return defaultPartitions;
    }

    public void setDefaultPartitions(int defaultPartitions) {
        this.defaultPartitions = defaultPartitions;
    }

    public int getMaxFetchRecords() {
        return maxFetchRecords;
    }

    public void setMaxFetchRecords(int maxFetchRecords) {
        this.maxFetchRecords = maxFetchRecords;
    }

    public long getGroupJoinWaitMs() {
        return groupJoinWaitMs;
    }

    public void setGroupJoinWaitMs(long groupJoinWaitMs) {
        this.groupJoinWaitMs = groupJoinWaitMs;
    }

    public BackendMode getBackend() {
        return backend;
    }

    public void setBackend(BackendMode backend) {
        this.backend = backend;
    }

    public String getNamesrvAddr() {
        return namesrvAddr;
    }

    public void setNamesrvAddr(String namesrvAddr) {
        this.namesrvAddr = namesrvAddr;
    }

    public String getTopicPrefix() {
        return topicPrefix;
    }

    public void setTopicPrefix(String topicPrefix) {
        this.topicPrefix = topicPrefix;
    }

    public Map<String, String> getTopicMapping() {
        return topicMapping;
    }

    public void setTopicMapping(Map<String, String> topicMapping) {
        this.topicMapping = topicMapping == null ? new LinkedHashMap<>() : new LinkedHashMap<>(topicMapping);
    }

    public boolean isReuseBrokerServer() {
        return reuseBrokerServer;
    }

    public void setReuseBrokerServer(boolean reuseBrokerServer) {
        this.reuseBrokerServer = reuseBrokerServer;
    }

    /**
     * Kafka 网关后端解析模式.
     */
    public enum BackendMode {
        /** 优先复用容器内 BrokerController，否则远程连接 NameServer/Broker. */
        AUTO,
        /** 仅使用容器内 BrokerController 的 BrokerKafkaBackend. */
        BROKER,
        /** 远程连接 NameServer/Broker（基于 z-mq 客户端协议）. */
        CLIENT,
        /** 不自动创建后端，必须由应用提供 KafkaBackend Bean. */
        PROVIDED
    }
}
