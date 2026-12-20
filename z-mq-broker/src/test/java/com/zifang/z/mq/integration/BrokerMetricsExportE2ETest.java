package com.zifang.z.mq.integration;

import com.zifang.z.mq.broker.BrokerConfig;
import com.zifang.z.mq.broker.BrokerController;
import com.zifang.z.mq.broker.metrics.BrokerMetrics;
import com.zifang.z.mq.client.producer.DefaultMQProducer;
import com.zifang.z.mq.common.message.Message;
import com.zifang.z.mq.common.protocol.SendResult;
import com.zifang.z.mq.common.protocol.SendStatus;
import com.zifang.z.mq.nameserver.NameServerController;
import com.zifang.z.mq.nameserver.NamesrvConfig;
import com.zifang.z.mq.remoting.netty.NettyClientConfig;
import com.zifang.z.mq.remoting.netty.NettyServerConfig;
import com.zifang.z.mq.store.MessageStoreConfig;
import com.zifang.z.mq.store.log.FlushDiskType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Broker 指标导出端点的真实链路验收：
 * 真起 broker → 真发消息 → {@code GET /metrics} 能读到本次计数增长；
 * 端点只读：写请求（POST/PUT/DELETE）一律 405，且 {@code /health} 可用。
 */
public class BrokerMetricsExportE2ETest {

    private static final long BAIL_OUT_MILLIS = 20_000L;
    private static final String BROKER_NAME = "MetricsBroker";
    private static final String CLUSTER_NAME = "MetricsCluster";
    private static final String TOPIC = "MetricsTopic";

    @TempDir
    Path tempDir;

    private NameServerController nameServer;
    private String namesrvAddr;
    private int metricsPort;
    private final List<BrokerController> launchedBrokers = new ArrayList<BrokerController>();
    private final List<DefaultMQProducer> launchedProducers = new ArrayList<DefaultMQProducer>();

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
    @DisplayName("指标端点：真发消息后 GET /metrics 计数增长，写请求一律 405")
    public void metricsEndpointServesLiveCountsAndIsReadOnly() throws Exception {
        startCluster();
        registerTopic(TOPIC);
        DefaultMQProducer producer = newProducer();

        long sendBefore = BrokerMetrics.getInstance().getTotalSendMessages();
        Message message = new Message();
        message.setTopic(TOPIC);
        message.setTags("M");
        message.setBody("metrics-hello".getBytes(StandardCharsets.UTF_8));
        SendResult sendResult = producer.send(message);
        assertEquals(SendStatus.SEND_OK, sendResult.getSendStatus(),
                "发送必须成功, errorMsg=" + sendResult.getErrorMsg());

        // GET /metrics（Prometheus 文本）
        HttpResp prom = http("GET", "/metrics", null);
        assertEquals(200, prom.status, "GET /metrics 必须 200");
        assertTrue(prom.contentType.contains("text/plain"), "Prometheus 内容类型, 实际=" + prom.contentType);
        long exportedSend = extractSum(prom.body, "z_mq_broker_send_total");
        assertTrue(exportedSend > sendBefore,
                "导出的 send_total 必须反映本次真实发送: before=" + sendBefore + " exported=" + exportedSend
                        + " body=" + prom.body);
        assertTrue(prom.body.contains("z_mq_broker_send_tps"), "必须导出 TPS 指标");
        assertTrue(prom.body.contains("z_mq_broker_store_size"), "必须导出存储大小指标");
        assertTrue(prom.body.contains("topic=\"" + TOPIC + "\""), "必须导出 topic 级指标, body=" + prom.body);

        // GET /metrics.json（JSON）
        HttpResp json = http("GET", "/metrics.json", null);
        assertEquals(200, json.status, "GET /metrics.json 必须 200");
        assertTrue(json.contentType.contains("application/json"), "JSON 内容类型, 实际=" + json.contentType);
        assertTrue(json.body.contains("\"sendTotal\":"), "JSON 导出必须含 sendTotal");
        assertTrue(json.body.contains("\"storeSize\":"), "JSON 导出必须含 storeSize");

        // GET /health
        HttpResp health = http("GET", "/health", null);
        assertEquals(200, health.status, "GET /health 必须 200");
        assertTrue(health.body.contains("UP"), "health 应返回 UP");

        // 写方法一律 405（只读）
        for (String method : new String[]{"POST", "PUT", "DELETE"}) {
            HttpResp write = http(method, "/metrics", "{}");
            assertEquals(405, write.status, method + " /metrics 必须 405（只读端点）");
            assertTrue(write.allowHeader.trim().toUpperCase().contains("GET"),
                    "405 响应应带 Allow: GET, 实际=" + write.allowHeader);
        }

        // 端点写请求不能改变计数
        long afterWrite = BrokerMetrics.getInstance().getTotalSendMessages();
        assertEquals(exportedSend, afterWrite, "写请求被拒后计数不得变化");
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
        metricsPort = freePort();
        bc.setMetricsPort(metricsPort);
        bc.setMetricsHost("127.0.0.1");

        NettyServerConfig nsc = new NettyServerConfig();
        nsc.setListenPort(freePort());
        BrokerController broker = new BrokerController(bc, msc, nsc);
        assertTrue(broker.initialize(), "BrokerController.initialize() 必须成功");
        broker.start();
        launchedBrokers.add(broker);

        awaitTrue("指标端点必须可访问", () -> {
            try {
                HttpResp r = http("GET", "/health", null);
                return r.status == 200;
            } catch (Exception e) {
                return false;
            }
        });
    }

    private DefaultMQProducer newProducer() throws Exception {
        DefaultMQProducer producer = new DefaultMQProducer("metrics-producer-" + System.nanoTime(),
                new NettyClientConfig());
        producer.setNamesrvAddr(namesrvAddr);
        producer.start();
        launchedProducers.add(producer);
        return producer;
    }

    private void registerTopic(String topic) throws Exception {
        // 直接对 broker 发 UPDATE_AND_CREATE_TOPIC 需共享客户端；这里用 nameserver 路由注册的最小路径：
        // 实际通过 producer 发消息时 broker 会按请求 topic 处理，但显式建 topic 更稳。
        com.zifang.z.mq.remoting.netty.NettyRemotingClient client =
                new com.zifang.z.mq.remoting.netty.NettyRemotingClient(new NettyClientConfig());
        client.start();
        try {
            io.netty.channel.Channel ch = client.getOrCreateChannel(namesrvAddr);
            com.zifang.z.mq.remoting.protocol.RemotingCommand req =
                    com.zifang.z.mq.remoting.protocol.RemotingCommand.createRequestCommand(
                            com.zifang.z.mq.remoting.protocol.RequestCode.UPDATE_AND_CREATE_TOPIC);
            req.addExtField("topic", topic);
            req.addExtField("readQueueNums", "1");
            req.addExtField("writeQueueNums", "1");
            com.zifang.z.mq.remoting.protocol.RemotingCommand resp =
                    client.invokeSync(ch, req, 10_000L);
            assertEquals(com.zifang.z.mq.remoting.netty.RemotingSysResponseCode.SUCCESS, resp.getCode(),
                    "注册 topic 必须成功, remark=" + resp.getRemark());
            awaitTrue("broker 路由进 nameserver", () -> {
                try {
                    com.zifang.z.mq.remoting.protocol.RemotingCommand r =
                            com.zifang.z.mq.remoting.protocol.RemotingCommand.createRequestCommand(
                                    com.zifang.z.mq.remoting.protocol.RequestCode.GET_ROUTE_BY_TOPIC);
                    r.addExtField("topic", topic);
                    com.zifang.z.mq.remoting.protocol.RemotingCommand resp2 =
                            client.invokeSync(ch, r, 10_000L);
                    return resp2 != null && resp2.getCode()
                            == com.zifang.z.mq.remoting.netty.RemotingSysResponseCode.SUCCESS
                            && resp2.getBody() != null;
                } catch (Exception e) {
                    return false;
                }
            });
        } finally {
            client.shutdown();
        }
    }

    private static final class HttpResp {
        int status;
        String contentType = "";
        String allowHeader = "";
        String body = "";
    }

    private HttpResp http(String method, String path, String body) throws Exception {
        URL url = new URL("http://127.0.0.1:" + metricsPort + path);
        HttpURLConnection conn = (HttpURLConnection) url.openConnection();
        conn.setRequestMethod(method);
        conn.setConnectTimeout(3_000);
        conn.setReadTimeout(5_000);
        if (body != null) {
            conn.setDoOutput(true);
            conn.setRequestProperty("Content-Type", "application/json");
            OutputStream out = conn.getOutputStream();
            try {
                out.write(body.getBytes(StandardCharsets.UTF_8));
            } finally {
                out.close();
            }
        }
        HttpResp resp = new HttpResp();
        resp.status = conn.getResponseCode();
        resp.contentType = conn.getContentType() == null ? "" : conn.getContentType();
        String allow = conn.getHeaderField("Allow");
        resp.allowHeader = allow == null ? "" : allow;
        InputStream in = resp.status >= 400 ? conn.getErrorStream() : conn.getInputStream();
        if (in != null) {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            byte[] buf = new byte[1024];
            int n;
            try {
                while ((n = in.read(buf)) != -1) {
                    bos.write(buf, 0, n);
                }
            } finally {
                in.close();
            }
            resp.body = new String(bos.toByteArray(), StandardCharsets.UTF_8);
        }
        conn.disconnect();
        return resp;
    }

    private static long extractSum(String body, String metric) {
        // 取不带 label 的聚合行: "<metric> <value>"
        Pattern p = Pattern.compile("(?m)^" + Pattern.quote(metric) + "\\s+(\\d+)\\s*$");
        Matcher m = p.matcher(body);
        assertTrue(m.find(), "导出文本里找不到指标 " + metric + ", body=" + body);
        return Long.parseLong(m.group(1));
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
                // 继续等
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
            System.err.println("[metrics-e2e] leftover: " + file.getAbsolutePath());
        }
    }
}
