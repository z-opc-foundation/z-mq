package com.zifang.z.mq.spring.kafka;

import com.zifang.z.mq.kafka.KafkaBackend;
import com.zifang.z.mq.kafka.KafkaRecord;
import com.zifang.z.mq.kafka.KafkaServer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Kafka 网关自动配置装配测试：默认关闭不启动、开启后随 Spring 生命周期启动/停止.
 */
class ZmqKafkaAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ZmqKafkaAutoConfiguration.class));

    @Test
    @DisplayName("默认禁用：不装配 KafkaServer/KafkaBackend，也不占用端口")
    void disabledByDefaultStartsNothing() throws Exception {
        int port = freePort();
        runner.withPropertyValues(
                        "zmq.kafka.port=" + port,
                        "zmq.kafka.host=127.0.0.1",
                        "spring.main.banner-mode=off")
                .run(ctx -> {
                    assertFalse(ctx.containsBean("zmqKafkaServer"), "默认应不创建 KafkaServer");
                    assertFalse(ctx.containsBean("zmqKafkaBackend"), "默认应不创建 KafkaBackend");
                    assertFalse(ctx.containsBean("zmqKafkaConfig"), "默认应不创建 KafkaConfig");
                });
        // 端口仍可绑定，证明没有启动监听
        try (ServerSocket socket = new ServerSocket()) {
            socket.bind(new InetSocketAddress("127.0.0.1", port));
            assertTrue(socket.isBound());
        }
    }

    @Test
    @DisplayName("显式开启 + 自定义 KafkaBackend：KafkaServer 启动并绑定随机端口，上下文关闭后停止")
    void enabledWithProvidedBackendStartsAndStops() {
        final KafkaServer[] holder = new KafkaServer[1];
        runner.withUserConfiguration(StubBackendConfig.class)
                .withPropertyValues(
                        "zmq.kafka.enabled=true",
                        "zmq.kafka.host=127.0.0.1",
                        "zmq.kafka.port=0",
                        "zmq.kafka.backend=provided",
                        "zmq.kafka.group-join-wait-ms=200",
                        "spring.main.banner-mode=off")
                .run(ctx -> {
                    KafkaServer server = ctx.getBean(KafkaServer.class);
                    holder[0] = server;
                    assertNotNull(server);
                    assertTrue(server.isRunning(), "KafkaServer 应已启动");
                    assertTrue(server.getBoundPort() > 0, "port=0 应绑定随机端口");
                    assertNotNull(ctx.getBean(KafkaBackend.class), "应使用应用提供的 KafkaBackend");
                });
        assertNotNull(holder[0]);
        assertFalse(holder[0].isRunning(), "Spring 上下文关闭后 KafkaServer 应停止");
    }

    @Test
    @DisplayName("backend=provided 但没有 KafkaBackend Bean 时快速失败")
    void providedModeWithoutBackendFailsFast() {
        runner.withPropertyValues(
                        "zmq.kafka.enabled=true",
                        "zmq.kafka.host=127.0.0.1",
                        "zmq.kafka.port=0",
                        "zmq.kafka.backend=provided",
                        "spring.main.banner-mode=off")
                .run(ctx -> {
                    assertNotNull(ctx.getStartupFailure(), "缺少 KafkaBackend 应启动失败");
                    assertTrue(rootMessage(ctx.getStartupFailure()).contains("KafkaBackend"),
                            "失败信息应明确提示缺少 KafkaBackend: " + rootMessage(ctx.getStartupFailure()));
                });
    }

    private static String rootMessage(Throwable t) {
        Throwable cur = t;
        while (cur.getCause() != null && cur.getCause() != cur) {
            cur = cur.getCause();
        }
        return String.valueOf(cur.getMessage());
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            socket.setReuseAddress(true);
            return socket.getLocalPort();
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class StubBackendConfig {
        @Bean
        KafkaBackend stubKafkaBackend() {
            return new StubKafkaBackend();
        }
    }

    static final class StubKafkaBackend implements KafkaBackend {
        private final AtomicBoolean created = new AtomicBoolean();

        @Override
        public List<String> listTopics() {
            return Collections.emptyList();
        }

        @Override
        public int partitionCount(String topic) {
            return created.get() ? 1 : -1;
        }

        @Override
        public boolean createTopic(String topic, int partitions) {
            return created.compareAndSet(false, true);
        }

        @Override
        public boolean deleteTopic(String topic) {
            return created.compareAndSet(true, false);
        }

        @Override
        public AppendResult append(String topic, int partition, List<KafkaRecord> records) {
            return AppendResult.ok(0L, new long[0]);
        }

        @Override
        public FetchResult fetch(String topic, int partition, long fetchOffset, int maxRecords) {
            return FetchResult.ok(Collections.emptyList(), 0L, 0L);
        }

        @Override
        public long logEndOffset(String topic, int partition) {
            return 0L;
        }

        @Override
        public long logStartOffset(String topic, int partition) {
            return 0L;
        }

        @Override
        public void commitOffset(String group, String topic, int partition, long offset, String metadata) {
        }

        @Override
        public Map<Integer, OffsetData> fetchOffsets(String group, String topic) {
            return Collections.emptyMap();
        }
    }
}
