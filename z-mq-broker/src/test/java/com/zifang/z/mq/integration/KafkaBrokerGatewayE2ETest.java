package com.zifang.z.mq.integration;

import com.zifang.z.mq.broker.BrokerConfig;
import com.zifang.z.mq.broker.BrokerController;
import com.zifang.z.mq.integration.support.PortAllocator;
import com.zifang.z.mq.kafka.KafkaBuffer;
import com.zifang.z.mq.kafka.KafkaRecord;
import com.zifang.z.mq.kafka.RecordBatchCodec;
import com.zifang.z.mq.nameserver.NameServerController;
import com.zifang.z.mq.nameserver.NamesrvConfig;
import com.zifang.z.mq.remoting.netty.NettyServerConfig;
import com.zifang.z.mq.store.MessageStoreConfig;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 真实 Broker + 真实 Socket 的 Kafka 线协议端到端用例：验证 Kafka 网关落的是 z-mq 自己的存储与位点表。
 */
class KafkaBrokerGatewayE2ETest {

    private static final short API_METADATA = 3;
    private static final short API_PRODUCE = 0;
    private static final short API_FETCH = 1;
    private static final short API_OFFSET_COMMIT = 8;
    private static final short API_OFFSET_FETCH = 9;

    @Test
    @DisplayName("E2E: Kafka 网关 Produce/Fetch/OffsetCommit 落 z-mq CommitLog 与 ConsumerOffsetManager")
    void kafkaGatewayBackedByZmqStore() throws Exception {
        int nsPort = PortAllocator.freePort();
        int brokerPort = PortAllocator.freePort();
        int kafkaPort = PortAllocator.freePort();
        File root = Files.createTempDirectory("zmq-kafka-it-" + UUID.randomUUID()).toFile();
        root.deleteOnExit();

        NamesrvConfig nsCfg = new NamesrvConfig();
        nsCfg.setKvConfigPath(root + "/kvConfig.json");
        NettyServerConfig nsNetty = new NettyServerConfig();
        nsNetty.setListenPort(nsPort);
        NameServerController namesrv = new NameServerController(nsCfg, nsNetty);
        assertTrue(namesrv.initialize());
        namesrv.start();

        BrokerConfig brokerConfig = new BrokerConfig();
        brokerConfig.setNamesrvAddr("localhost:" + nsPort);
        brokerConfig.setBrokerName("KafkaBridgeBroker");
        brokerConfig.setBrokerClusterName("KafkaBridgeCluster");
        brokerConfig.setBrokerIp1("localhost");
        brokerConfig.setListenPort(brokerPort);
        brokerConfig.setKafkaHost("127.0.0.1");
        brokerConfig.setKafkaPort(kafkaPort);
        brokerConfig.setKafkaDefaultPartitions(2);

        MessageStoreConfig storeConfig = new MessageStoreConfig();
        storeConfig.setStorePathRootDir(root + "/broker");
        storeConfig.setStorePathCommitLog(root + "/broker/commitlog");
        storeConfig.setMappedFileSizeCommitLog(1024 * 1024);
        NettyServerConfig brokerNetty = new NettyServerConfig();
        brokerNetty.setListenPort(brokerPort);

        BrokerController broker = new BrokerController(brokerConfig, storeConfig, brokerNetty);
        try {
            assertTrue(broker.initialize());
            broker.start();
            assertNotNull(broker.getKafkaServer());
            assertTrue(broker.getKafkaServer().isRunning());

            try (Socket socket = new Socket("127.0.0.1", kafkaPort)) {
                socket.setSoTimeout(10_000);
                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                DataInputStream in = new DataInputStream(socket.getInputStream());

                // 1) Metadata v4 自动建 topic（2 分区）
                KafkaBuffer.Writer metadata = new KafkaBuffer.Writer();
                metadata.writeInt32(1);
                metadata.writeString("orders");
                metadata.writeBoolean(true);
                KafkaBuffer mr = call(out, in, API_METADATA, (short) 4, metadata);
                mr.readInt32(); // throttle
                assertEquals(1, mr.readInt32(), "broker count");
                mr.readInt32();
                mr.readString();
                mr.readInt32();
                mr.readString();
                mr.readString();
                mr.readInt32();
                assertEquals(1, mr.readInt32(), "topic count");
                assertEquals(0, mr.readInt16());
                mr.readString();
                mr.readBoolean();
                assertEquals(2, mr.readInt32(), "partition count");
                assertNotNull(broker.getTopicConfigManager().selectTopicConfig("orders"));

                // 2) Produce v7：2 条记录（带 key/header）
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
                assertEquals(0, pr.readInt16());
                assertEquals(0L, pr.readInt64(), "base offset");
                assertEquals(2L, broker.getCommitLog().getQueueIndex().getMaxOffset("orders", 0));

                // 3) Fetch v6 原样拉回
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
                assertEquals(0, fr.readInt16());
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

                // 4) OffsetCommit v5 → 落 ConsumerOffsetManager，OffsetFetch v4 读回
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
                assertEquals(0, cr.readInt16());
                assertEquals(1L, broker.getConsumerOffsetManager().queryOffsetByGroup("orders", "g1").get("0"));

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
                assertEquals(1L, ofr.readInt64());
                assertNull(ofr.readString());
                assertEquals(0, ofr.readInt16());
                assertEquals(0, ofr.readInt16());
            }
        } finally {
            broker.shutdown();
            namesrv.shutdown();
        }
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
