package com.zifang.z.mq.spring.kafka;

import com.zifang.z.mq.kafka.KafkaBuffer;
import com.zifang.z.mq.kafka.KafkaRecord;
import com.zifang.z.mq.kafka.KafkaServer;
import com.zifang.z.mq.kafka.RecordBatchCodec;
import com.zifang.z.mq.spring.host.support.EmbeddedZmqCluster;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Configuration;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 端到端测试：Spring Boot Starter 仅通过配置开启 Kafka 兼容网关（client 后端 + Topic 前缀映射），
 * 用真实 Kafka 线协议帧完成 Metadata(自动建 Topic) / Produce / Fetch / OffsetCommit / OffsetFetch.
 */
class ZmqKafkaGatewayE2ETest {

    private static final short API_METADATA = 3;
    private static final short API_PRODUCE = 0;
    private static final short API_FETCH = 1;
    private static final short API_OFFSET_COMMIT = 8;
    private static final short API_OFFSET_FETCH = 9;

    @Test
    @DisplayName("E2E: starter 自动装配 Kafka 网关，client 后端经 z-mq 协议读写并支持 topic 前缀映射")
    void starterAutoConfiguredKafkaGatewayWorksEndToEnd() throws Exception {
        EmbeddedZmqCluster cluster = EmbeddedZmqCluster.start();
        ConfigurableApplicationContext ctx = null;
        try {
            ctx = new SpringApplicationBuilder(KafkaGatewayApp.class)
                    .web(WebApplicationType.NONE)
                    .properties(
                            "zmq.enabled=false",
                            "zmq.kafka.enabled=true",
                            "zmq.kafka.host=127.0.0.1",
                            "zmq.kafka.port=0",
                            "zmq.kafka.advertised-host=127.0.0.1",
                            "zmq.kafka.backend=client",
                            "zmq.kafka.namesrv-addr=" + cluster.namesrvAddr(),
                            "zmq.kafka.default-partitions=2",
                            "zmq.kafka.topic-prefix=kx-",
                            "zmq.kafka.group-join-wait-ms=200",
                            "zmq.kafka.max-fetch-records=100",
                            "spring.main.banner-mode=off",
                            "logging.level.root=WARN")
                    .run();

            KafkaServer server = ctx.getBean(KafkaServer.class);
            assertNotNull(server);
            assertTrue(server.isRunning(), "KafkaServer 应随 Spring 上下文启动");
            int kafkaPort = server.getBoundPort();
            assertTrue(kafkaPort > 0, "port=0 应绑定随机端口");

            try (Socket socket = new Socket("127.0.0.1", kafkaPort)) {
                socket.setSoTimeout(8000);
                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                DataInputStream in = new DataInputStream(socket.getInputStream());

                // 1) Metadata v4：自动建 Topic（Kafka 名 orders → z-mq 名 kx-orders，2 分区）
                KafkaBuffer.Writer metadata = new KafkaBuffer.Writer();
                metadata.writeInt32(1);
                metadata.writeString("orders");
                metadata.writeBoolean(true);
                KafkaBuffer mr = call(out, in, API_METADATA, (short) 4, metadata);
                mr.readInt32(); // throttle
                assertEquals(1, mr.readInt32(), "broker count");
                assertEquals(0, mr.readInt32(), "broker id");
                assertEquals("127.0.0.1", mr.readString());
                assertEquals(kafkaPort, mr.readInt32());
                mr.readString(); // rack
                mr.readString(); // cluster id
                mr.readInt32(); // controller id
                assertEquals(1, mr.readInt32(), "topic count");
                assertEquals(0, mr.readInt16(), "topic error");
                assertEquals("orders", mr.readString());
                assertFalse(mr.readBoolean(), "is_internal");
                assertEquals(2, mr.readInt32(), "partition count");

                // 映射后的 z-mq topic 已在 NameServer 路由表中
                String route = cluster.routeJson("kx-orders");
                assertTrue(route.contains("responseCode=0"), "映射后的 topic 应有路由: " + route);
                assertTrue(route.contains("StarterTestBroker"), "路由应绑定到测试 broker: " + route);
                String topics = cluster.topicListJson();
                assertTrue(topics.contains("kx-orders"), "nameserver topic 列表应包含映射后的 topic: " + topics);

                // 2) Produce v7：两条记录（带 key/header）
                KafkaRecord r1 = new KafkaRecord("k1".getBytes(StandardCharsets.UTF_8),
                        "hello".getBytes(StandardCharsets.UTF_8), 5000L);
                r1.setOffset(0);
                r1.addHeader("trace", "abc".getBytes(StandardCharsets.UTF_8));
                KafkaRecord r2 = new KafkaRecord(null, "world".getBytes(StandardCharsets.UTF_8), 5001L);
                r2.setOffset(1);
                byte[] batch = RecordBatchCodec.encodeBatch(Arrays.asList(r1, r2));

                KafkaBuffer.Writer produce = new KafkaBuffer.Writer();
                produce.writeString(null);
                produce.writeInt16(1);
                produce.writeInt32(3000);
                produce.writeInt32(1);
                produce.writeString("orders");
                produce.writeInt32(1);
                produce.writeInt32(0);
                produce.writeBytes(batch);
                KafkaBuffer pr = call(out, in, API_PRODUCE, (short) 7, produce);
                pr.readInt32(); // throttle
                assertEquals(1, pr.readInt32());
                assertEquals("orders", pr.readString());
                assertEquals(1, pr.readInt32());
                assertEquals(0, pr.readInt32());
                assertEquals(0, pr.readInt16(), "produce error");
                assertEquals(0L, pr.readInt64(), "base offset");

                // 3) Fetch v6：从 offset 0 拉回两条记录
                KafkaBuffer.Writer fetch = new KafkaBuffer.Writer();
                fetch.writeInt32(-1);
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
                KafkaBuffer fr = call(out, in, API_FETCH, (short) 6, fetch);
                fr.readInt32(); // throttle
                assertEquals(1, fr.readInt32());
                assertEquals("orders", fr.readString());
                assertEquals(1, fr.readInt32());
                assertEquals(0, fr.readInt32());
                assertEquals(0, fr.readInt16(), "fetch error");
                assertEquals(2L, fr.readInt64(), "high watermark");
                fr.readInt64(); // last stable
                fr.readInt64(); // log start
                fr.readInt32(); // aborted tx
                byte[] records = fr.readBytes();
                List<KafkaRecord> got = RecordBatchCodec.decodeProduceRecords(records);
                assertEquals(2, got.size());
                assertEquals(0, got.get(0).getOffset());
                assertArrayEquals("k1".getBytes(StandardCharsets.UTF_8), got.get(0).getKey());
                assertArrayEquals("hello".getBytes(StandardCharsets.UTF_8), got.get(0).getValue());
                assertArrayEquals("abc".getBytes(StandardCharsets.UTF_8), got.get(0).getHeaders().get("trace"));
                assertEquals(1, got.get(1).getOffset());
                assertArrayEquals("world".getBytes(StandardCharsets.UTF_8), got.get(1).getValue());

                // 4) OffsetCommit v5：group g1 / orders / partition 0 -> 1
                KafkaBuffer.Writer commit = new KafkaBuffer.Writer();
                commit.writeString("g1");
                commit.writeInt32(1);
                commit.writeString("m1");
                commit.writeInt32(1);
                commit.writeString("orders");
                commit.writeInt32(1);
                commit.writeInt32(0);
                commit.writeInt64(1L);
                commit.writeInt64(System.currentTimeMillis());
                commit.writeString("meta");
                KafkaBuffer cr = call(out, in, API_OFFSET_COMMIT, (short) 5, commit);
                cr.readInt32();
                assertEquals(1, cr.readInt32());
                assertEquals("orders", cr.readString());
                assertEquals(1, cr.readInt32());
                assertEquals(0, cr.readInt32());
                assertEquals(0, cr.readInt16(), "commit error");

                // 5) OffsetFetch v4：读回位点 1
                KafkaBuffer.Writer offsetFetch = new KafkaBuffer.Writer();
                offsetFetch.writeString("g1");
                offsetFetch.writeInt32(1);
                offsetFetch.writeString("orders");
                offsetFetch.writeInt32(1);
                offsetFetch.writeInt32(0);
                KafkaBuffer ofr = call(out, in, API_OFFSET_FETCH, (short) 4, offsetFetch);
                ofr.readInt32();
                assertEquals(1, ofr.readInt32());
                assertEquals("orders", ofr.readString());
                assertEquals(1, ofr.readInt32());
                assertEquals(0, ofr.readInt32());
                assertEquals(1L, ofr.readInt64(), "committed offset");
                assertNull(ofr.readString(), "z-mq 位点表不保存 metadata");
                assertEquals(0, ofr.readInt16());
                assertEquals(0, ofr.readInt16());
            }

            // Spring 上下文关闭后，KafkaServer 随生命周期停止
            ctx.close();
            ctx = null;
            assertFalse(server.isRunning(), "关闭 Spring 上下文后 KafkaServer 应停止");
        } finally {
            if (ctx != null) {
                ctx.close();
            }
            cluster.close();
        }
    }

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    public static class KafkaGatewayApp {
    }

    private static KafkaBuffer call(DataOutputStream out, DataInputStream in,
                                    short apiKey, short apiVersion, KafkaBuffer.Writer body) throws Exception {
        KafkaBuffer.Writer w = new KafkaBuffer.Writer();
        w.writeInt16(apiKey);
        w.writeInt16(apiVersion);
        w.writeInt32(7);
        w.writeString("it");
        if (body != null) {
            w.writeRaw(body.toByteArray());
        }
        byte[] frame = w.toByteArray();
        out.writeInt(frame.length);
        out.write(frame);
        out.flush();
        int len = in.readInt();
        byte[] resp = new byte[len];
        in.readFully(resp);
        KafkaBuffer rb = new KafkaBuffer(resp);
        assertEquals(7, rb.readInt32());
        return rb;
    }
}
