package com.zifang.z.mq.integration;

import com.zifang.z.mq.broker.BrokerConfig;
import com.zifang.z.mq.broker.BrokerController;
import com.zifang.z.mq.broker.delay.DelayedMessageService;
import com.zifang.z.mq.broker.processor.PullMessageProcessor;
import com.zifang.z.mq.client.producer.DefaultMQProducer;
import com.zifang.z.mq.common.message.Message;
import com.zifang.z.mq.common.message.MessageExt;
import com.zifang.z.mq.common.protocol.PullResultPayload;
import com.zifang.z.mq.common.protocol.SendResult;
import com.zifang.z.mq.common.protocol.SendStatus;
import com.zifang.z.mq.common.util.JsonCodec;
import com.zifang.z.mq.nameserver.NameServerController;
import com.zifang.z.mq.nameserver.NamesrvConfig;
import com.zifang.z.mq.remoting.netty.NettyClientConfig;
import com.zifang.z.mq.remoting.netty.NettyRemotingClient;
import com.zifang.z.mq.remoting.netty.NettyServerConfig;
import com.zifang.z.mq.remoting.netty.RemotingSysResponseCode;
import com.zifang.z.mq.remoting.protocol.RemotingCommand;
import com.zifang.z.mq.remoting.protocol.RequestCode;
import com.zifang.z.mq.store.MessageStoreConfig;
import com.zifang.z.mq.store.log.CommitLog;
import com.zifang.z.mq.store.log.FlushDiskType;
import io.netty.channel.Channel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * 延迟消息的真实链路验收：
 * producer 设置 {@code delayTimeLevel} → 真 RPC → broker 落调度 topic → 到期前原 topic 拉不到 →
 * 到期后原 topic 拉得到（topic/queueId/body 正确），且非法级别明确失败。
 * 所有断言都走 SendMessageProcessor / PullMessageProcessor / 真 remoting 通道，不直接 new ScheduleMessageService 自证。
 */
public class DelayedMessageE2ETest {

    private static final long BAIL_OUT_MILLIS = 30_000L;
    private static final String BROKER_NAME = "DelayBroker";
    private static final String CLUSTER_NAME = "DelayCluster";
    private static final String TOPIC = "DelayTopic";
    private static final int QUEUE_ID = 0;

    /** 默认级别 2 = 5s，留足"到期前拉不到"的窗口. */
    private static final int DELAY_LEVEL_5S = 2;

    @TempDir
    Path tempDir;

    private NameServerController nameServer;
    private String namesrvAddr;
    private String brokerAddr;
    private final List<BrokerController> launchedBrokers = new ArrayList<BrokerController>();
    private final List<DefaultMQProducer> launchedProducers = new ArrayList<DefaultMQProducer>();
    private final List<NettyRemotingClient> clients = new ArrayList<NettyRemotingClient>();
    private NettyRemotingClient wireClient;

    @AfterEach
    public void tearDown() {
        for (DefaultMQProducer p : launchedProducers) {
            try {
                p.shutdown();
            } catch (Exception ignore) {
                // ignore
            }
        }
        launchedProducers.clear();
        for (NettyRemotingClient c : clients) {
            try {
                c.shutdown();
            } catch (Exception ignore) {
                // ignore
            }
        }
        clients.clear();
        for (BrokerController b : launchedBrokers) {
            try {
                b.shutdown();
            } catch (Exception ignore) {
                // ignore
            }
        }
        launchedBrokers.clear();
        if (nameServer != null) {
            nameServer.shutdown();
            nameServer = null;
        }
        deleteRecursively(tempDir.toFile());
    }

    @Test
    @DisplayName("延迟消息：到期前原 topic 拉不到，到期后真拉到，且 topic/queueId/body 正确")
    public void delayedMessageInvisibleBeforeExpiryAndReadableAfter() throws Exception {
        startCluster();
        registerTopic(TOPIC);
        BrokerController broker = lastBroker();
        DefaultMQProducer producer = newProducer();

        Message message = newMessage("delayed-hello");
        message.setDelayTimeLevel(DELAY_LEVEL_5S);
        SendResult sendResult = producer.send(message);
        assertEquals(SendStatus.SEND_OK, sendResult.getSendStatus(),
                "带合法延迟级别的发送必须应答 SEND_OK, errorMsg=" + sendResult.getErrorMsg());

        // 到期前：原 topic 上一条都没有（调度记录只在内部 topic 里）
        List<MessageExt> beforeExpiry = pullFrom(broker, TOPIC, QUEUE_ID);
        assertEquals(0, beforeExpiry.size(),
                "到期前原 topic 必须拉不到延迟消息, 实际: " + describe(beforeExpiry));

        // 到期后：原 topic 上恰好出现那一条，正文与目标队列都不变
        awaitTrue("延迟消息到期后必须能从原 topic 拉到", () -> {
            try {
                return !pullFrom(broker, TOPIC, QUEUE_ID).isEmpty();
            } catch (Exception e) {
                return false;
            }
        });
        List<MessageExt> afterExpiry = pullFrom(broker, TOPIC, QUEUE_ID);
        assertEquals(1, afterExpiry.size(), "到期后应恰好一条, 实际: " + describe(afterExpiry));
        MessageExt arrived = afterExpiry.get(0);
        assertEquals(TOPIC, arrived.getTopic());
        assertEquals(QUEUE_ID, arrived.getQueueId());
        assertEquals("delayed-hello", new String(arrived.getBody(), StandardCharsets.UTF_8));
        // 内部调度属性不泄漏给业务消息
        assertEquals(null, arrived.getProperty(DelayedMessageService.PROP_REAL_TOPIC));
        assertEquals(null, arrived.getProperty(DelayedMessageService.PROP_REAL_QUEUE_ID));
        assertEquals(null, arrived.getProperty(DelayedMessageService.PROP_EXPIRE_AT));

        // 调度 topic 里可见那条落盘记录（掉电不丢的载体）
        CommitLog commitLog = broker.getCommitLog();
        List<MessageExt> scheduled = commitLog.pullMessage(
                DelayedMessageService.SCHEDULE_TOPIC, DelayedMessageService.SCHEDULE_QUEUE_ID, 0L, 100);
        assertTrue(scheduled.size() >= 1, "调度 topic 必须有落盘记录");
    }

    @Test
    @DisplayName("延迟消息：非法级别（level 19）发送明确失败，不落原 topic")
    public void invalidDelayLevelIsRejected() throws Exception {
        startCluster();
        registerTopic(TOPIC);
        BrokerController broker = lastBroker();
        DefaultMQProducer producer = newProducer();

        Message message = newMessage("bad-level");
        message.setDelayTimeLevel(19);
        SendResult sendResult = producer.send(message);
        assertEquals(SendStatus.SEND_FAILED, sendResult.getSendStatus(),
                "越界延迟级别必须失败而不是静默成功");
        assertNotNull(sendResult.getErrorMsg());
        List<MessageExt> pulled = pullFrom(broker, TOPIC, QUEUE_ID);
        assertEquals(0, pulled.size(), "被拒的延迟消息不许出现在原 topic");
    }

    @Test
    @DisplayName("延迟消息：broker 重启后从盘上恢复未到期的延迟消息并在到期后投出")
    public void pendingDelayedMessageRecoveredAcrossBrokerRestart() throws Exception {
        startCluster();
        registerTopic(TOPIC);
        BrokerController broker = lastBroker();
        DefaultMQProducer producer = newProducer();

        Message message = newMessage("delayed-survive-restart");
        message.setDelayTimeLevel(DELAY_LEVEL_5S);
        SendResult sendResult = producer.send(message);
        assertEquals(SendStatus.SEND_OK, sendResult.getSendStatus());

        // 重启前原 topic 拉不到
        assertEquals(0, pullFrom(broker, TOPIC, QUEUE_ID).size(), "重启前原 topic 不得可见");

        // 同 store 重启 broker
        broker.shutdown();
        startBrokerOnSameStore();
        BrokerController restarted = lastBroker();
        awaitTrue("重启后到期仍应投回原 topic", () -> {
            try {
                return !pullFrom(restarted, TOPIC, QUEUE_ID).isEmpty();
            } catch (Exception e) {
                return false;
            }
        });
        List<MessageExt> afterExpiry = pullFrom(restarted, TOPIC, QUEUE_ID);
        assertEquals(1, afterExpiry.size(), "重启恢复后应恰好投出一条, 实际: " + describe(afterExpiry));
        assertEquals("delayed-survive-restart",
                new String(afterExpiry.get(0).getBody(), StandardCharsets.UTF_8));
    }

    // ==================== helpers ====================

    private void startCluster() throws Exception {
        int nsPort = freePort();
        NamesrvConfig nsCfg = new NamesrvConfig();
        nsCfg.setKvConfigPath(tempDir.resolve("kvConfig.json").toString());
        NettyServerConfig nsNetty = new NettyServerConfig();
        nsNetty.setListenPort(nsPort);
        nameServer = new NameServerController(nsCfg, nsNetty);
        assertTrue(nameServer.initialize(), "NameServer.initialize() 必须成功");
        nameServer.start();
        namesrvAddr = "127.0.0.1:" + nsPort;
        startBrokerOnSameStore();
    }

    private void startBrokerOnSameStore() throws Exception {
        MessageStoreConfig msc = new MessageStoreConfig();
        String root = tempDir.resolve("broker").toString();
        msc.setStorePathRootDir(root);
        msc.setStorePathCommitLog(root + File.separator + "commitlog");
        msc.setMappedFileSizeCommitLog(1024 * 1024);
        msc.setFlushDiskType(FlushDiskType.SYNC_FLUSH);

        BrokerConfig bc = new BrokerConfig();
        bc.setBrokerName(BROKER_NAME);
        bc.setBrokerClusterName(CLUSTER_NAME);
        bc.setNamesrvAddr(namesrvAddr);

        NettyServerConfig nsc = new NettyServerConfig();
        int port = freePort();
        nsc.setListenPort(port);

        BrokerController broker = new BrokerController(bc, msc, nsc);
        assertTrue(broker.initialize(), "BrokerController.initialize() 必须成功");
        broker.start();
        launchedBrokers.add(broker);
        brokerAddr = "127.0.0.1:" + port;
    }

    private BrokerController lastBroker() {
        return launchedBrokers.get(launchedBrokers.size() - 1);
    }

    private DefaultMQProducer newProducer() throws Exception {
        DefaultMQProducer producer = new DefaultMQProducer("delay-producer-" + System.nanoTime(),
                new NettyClientConfig());
        producer.setNamesrvAddr(namesrvAddr);
        producer.start();
        launchedProducers.add(producer);
        return producer;
    }

    private static Message newMessage(String body) {
        Message message = new Message();
        message.setTopic(TOPIC);
        message.setTags("DLY");
        message.setKeys("delay-key");
        message.setBody(body.getBytes(StandardCharsets.UTF_8));
        return message;
    }

    private List<MessageExt> pullFrom(BrokerController broker, String topic, int queueId) throws Exception {
        PullMessageProcessor processor = new PullMessageProcessor(broker);
        RemotingCommand req = RemotingCommand.createRequestCommand(RequestCode.PULL_MESSAGE);
        req.addExtField("topic", topic);
        req.addExtField("queueId", String.valueOf(queueId));
        req.addExtField("offset", "0");
        req.addExtField("maxNum", "1000");
        RemotingCommand resp = processor.processRequest(null, req);
        assertEquals(RemotingSysResponseCode.SUCCESS, resp.getCode(),
                "读 topic=" + topic + "@" + queueId + " 必须应答, remark=" + resp.getRemark());
        PullResultPayload payload = JsonCodec.decode(resp.getBody(), PullResultPayload.class);
        if (payload == null || payload.getMessages() == null) {
            return new ArrayList<MessageExt>();
        }
        return payload.getMessages();
    }

    private static String describe(List<MessageExt> messages) {
        StringBuilder sb = new StringBuilder();
        for (MessageExt m : messages) {
            sb.append(m.getTopic()).append('@').append(m.getQueueId()).append('/')
                    .append(m.getQueueOffset()).append("[").append(m.getMsgId()).append("] ");
        }
        return sb.toString();
    }

    private void registerTopic(String topic) throws Exception {
        RemotingCommand req = RemotingCommand.createRequestCommand(RequestCode.UPDATE_AND_CREATE_TOPIC);
        req.addExtField("topic", topic);
        req.addExtField("readQueueNums", "1");
        req.addExtField("writeQueueNums", "1");
        RemotingCommand resp = askNameserver(req);
        assertEquals(RemotingSysResponseCode.SUCCESS, resp.getCode(),
                "注册 topic " + topic + " 必须成功, remark=" + resp.getRemark());
        awaitTrue("broker 的注册要先进 nameserver 的路由表", () -> {
            try {
                RemotingCommand r = askNameserver(routeRequest(topic));
                return r.getCode() == RemotingSysResponseCode.SUCCESS && r.getBody() != null;
            } catch (Exception e) {
                return false;
            }
        });
    }

    private static RemotingCommand routeRequest(String topic) {
        RemotingCommand req = RemotingCommand.createRequestCommand(RequestCode.GET_ROUTE_BY_TOPIC);
        req.addExtField("topic", topic);
        return req;
    }

    private RemotingCommand askNameserver(RemotingCommand request) throws Exception {
        NettyRemotingClient client = sharedClient();
        Channel channel = client.getOrCreateChannel(namesrvAddr);
        assertNotNull(channel, "连不上 nameserver: " + namesrvAddr);
        RemotingCommand resp = client.invokeSync(channel, request, 10_000L);
        assertNotNull(resp, "nameserver 没回应: code=" + request.getCode());
        return resp;
    }

    private NettyRemotingClient sharedClient() {
        if (wireClient == null) {
            wireClient = new NettyRemotingClient(new NettyClientConfig());
            wireClient.start();
            clients.add(wireClient);
        }
        return wireClient;
    }

    private interface Condition {
        boolean holds();
    }

    private static void awaitTrue(String what, Condition condition) {
        long deadline = System.currentTimeMillis() + BAIL_OUT_MILLIS;
        while (true) {
            try {
                if (condition.holds()) {
                    return;
                }
            } catch (Exception e) {
                // 未就绪，继续等
            }
            if (System.currentTimeMillis() >= deadline) {
                fail("等满 " + BAIL_OUT_MILLIS + "ms 仍然不成立：" + what);
            }
            try {
                Thread.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail("等待被中断: " + what);
            }
        }
    }

    private static int freePort() throws Exception {
        ServerSocket probe = new ServerSocket(0);
        try {
            return probe.getLocalPort();
        } finally {
            probe.close();
        }
    }

    private static void deleteRecursively(File file) {
        if (file == null || !file.exists()) {
            return;
        }
        if (file.isDirectory()) {
            File[] children = file.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursively(child);
                }
            }
        }
        if (!file.delete()) {
            System.err.println("[delay-e2e] leftover: " + file.getAbsolutePath());
        }
    }
}
