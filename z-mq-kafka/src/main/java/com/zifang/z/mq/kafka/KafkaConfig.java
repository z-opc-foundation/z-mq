package com.zifang.z.mq.kafka;

/**
 * Kafka 协议网关配置.
 * <p>
 * 默认端口 9092，可通过系统属性 / 环境变量 {@code KAFKA_PORT} 覆盖；
 * 端口设为 0 表示不启用 Kafka 兼容网关（嵌入式测试默认关闭，显式开启才监听）。
 */
public class KafkaConfig {

    private String host = System.getProperty("kafkaHost", "0.0.0.0");

    private int port = resolveDefaultPort();

    /** Broker 对外公布 host（Metadata / FindCoordinator 返回给客户端连接的地址）。 */
    private String advertisedHost = System.getProperty("kafkaAdvertisedHost", "localhost");

    /** 对外公布端口，默认等于监听端口。 */
    private int advertisedPort = -1;

    private int brokerId = 0;

    private String clusterId = "z-mq-cluster";

    /** Metadata 请求未带 topic 自动建 Topic 开关。 */
    private boolean autoCreateTopics = true;

    /** 自动建 Topic 时的默认分区数。 */
    private int defaultPartitions = 4;

    /** 单个 Fetch 响应最多返回记录数。 */
    private int maxFetchRecords = 500;

    private static int resolveDefaultPort() {
        String proxy = System.getProperty("z.mq.kafka.port");
        if (proxy != null && !proxy.isEmpty()) {
            return Integer.parseInt(proxy.trim());
        }
        String env = System.getenv("KAFKA_PORT");
        if (env != null && !env.isEmpty()) {
            try {
                return Integer.parseInt(env.trim());
            } catch (NumberFormatException ignored) {
                // fall through
            }
        }
        return 0;
    }

    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }

    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }

    public String getAdvertisedHost() { return advertisedHost; }
    public void setAdvertisedHost(String advertisedHost) { this.advertisedHost = advertisedHost; }

    public int getAdvertisedPort() { return advertisedPort > 0 ? advertisedPort : port; }
    public void setAdvertisedPort(int advertisedPort) { this.advertisedPort = advertisedPort; }

    public int getBrokerId() { return brokerId; }
    public void setBrokerId(int brokerId) { this.brokerId = brokerId; }

    public String getClusterId() { return clusterId; }
    public void setClusterId(String clusterId) { this.clusterId = clusterId; }

    public boolean isAutoCreateTopics() { return autoCreateTopics; }
    public void setAutoCreateTopics(boolean autoCreateTopics) { this.autoCreateTopics = autoCreateTopics; }

    public int getDefaultPartitions() { return defaultPartitions; }
    public void setDefaultPartitions(int defaultPartitions) { this.defaultPartitions = defaultPartitions; }

    public int getMaxFetchRecords() { return maxFetchRecords; }
    public void setMaxFetchRecords(int maxFetchRecords) { this.maxFetchRecords = maxFetchRecords; }
}
