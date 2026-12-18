package com.zifang.z.mq.nameserver.processor;

import com.zifang.z.mq.common.BrokerData;
import com.zifang.z.mq.common.QueueData;
import com.zifang.z.mq.common.RegisterBrokerResult;
import com.zifang.z.mq.common.TopicConfig;
import com.zifang.z.mq.common.TopicRouteData;
import com.zifang.z.mq.common.protocol.SendResult;
import com.zifang.z.mq.common.util.JsonCodec;
import com.zifang.z.mq.nameserver.NameServerController;
import com.zifang.z.mq.remoting.common.RemotingHelper;
import com.zifang.z.mq.remoting.netty.NettyRemotingAbstract;
import com.zifang.z.mq.remoting.netty.RemotingSysResponseCode;
import com.zifang.z.mq.remoting.protocol.RemotingCommand;
import com.zifang.z.mq.remoting.protocol.RequestCode;
import io.netty.channel.ChannelHandlerContext;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.List;

/**
 * NameServer 默认请求处理器（对标 RocketMQ DefaultRequestProcessor）.
 * <p>
 * 负责路由 / 注册 / KV 等所有 NameServer 侧协议命令的统一处理。
 */
public class DefaultRequestProcessor implements NettyRemotingAbstract.NettyRequestProcessor {

    private static final Logger log = LogManager.getLogger(DefaultRequestProcessor.class);

    private final NameServerController nameServerController;

    public DefaultRequestProcessor(NameServerController nameServerController) {
        this.nameServerController = nameServerController;
    }

    @Override
    public RemotingCommand processRequest(ChannelHandlerContext ctx, RemotingCommand request) throws Exception {
        if (ctx != null) {
            log.debug("recv request: {} from {}", request.getCode(), RemotingHelper.parseChannelRemoteAddr(ctx.channel()));
        }
        switch (request.getCode()) {
            case RequestCode.REGISTER_BROKER:
                return handleRegisterBroker(ctx, request);
            case RequestCode.UNREGISTER_BROKER:
                return handleUnregisterBroker(request);
            case RequestCode.GET_ROUTEINFO_BY_TOPIC:
                return handleGetRouteInfoByTopic(request);
            case RequestCode.GET_ROUTE_BY_TOPIC:
                return handleGetRouteInfoByTopic(request);
            case RequestCode.GET_BROKER_CLUSTER_INFO:
                return handleGetBrokerClusterInfo(request);
            case RequestCode.GET_ALL_TOPIC_LIST:
                return handleGetAllTopicList(request);
            case RequestCode.UPDATE_AND_CREATE_TOPIC:
                return handleUpdateAndCreateTopic(request);
            case RequestCode.DELETE_TOPIC:
                return handleDeleteTopic(request);
            default:
                RemotingCommand response = RemotingCommand.createResponseCommand(
                        RemotingSysResponseCode.REQUEST_CODE_NOT_SUPPORTED);
                response.setOpaque(request.getOpaque());
                response.setRemark("code " + request.getCode() + " not supported");
                return response;
        }
    }

    @Override
    public boolean rejectRequest() {
        return false;
    }

    /**
     * Broker 注册。
     */
    private RemotingCommand handleRegisterBroker(ChannelHandlerContext ctx, RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(RemotingSysResponseCode.SUCCESS);
        response.setOpaque(request.getOpaque());

        String clusterName = request.getExtField("clusterName");
        String brokerAddr = request.getExtField("brokerAddr");
        String brokerName = request.getExtField("brokerName");
        String brokerIdStr = request.getExtField("brokerId");
        String haServerAddr = request.getExtField("haServerAddr");
        if (clusterName == null || brokerAddr == null || brokerName == null || brokerIdStr == null) {
            response.setCode(RemotingSysResponseCode.SYSTEM_ERROR);
            response.setRemark("clusterName/brokerAddr/brokerName/brokerId required");
            return response;
        }

        long brokerId = Long.parseLong(brokerIdStr);

        // 解析 TopicConfig 列表 (Body 为 List<TopicConfig> JSON)
        List<TopicConfig> topicConfigList = null;
        if (request.getBody() != null && request.getBody().length > 0) {
            try {
                topicConfigList = JsonCodec.decodeList(request.getBody(), TopicConfig.class);
            } catch (Exception e) {
                log.warn("decode topicConfigList failed", e);
            }
        }

        RegisterBrokerResult result = nameServerController.getRouteInfoManager().registerBroker(
                clusterName, brokerAddr, brokerName, brokerId, haServerAddr,
                ctx == null ? null : ctx.channel());

        // 把 TopicConfig 注册进 topicQueueTable。注册报文是 broker 的【全量快照】，
        // 但"快照里没有"有两种含义，syncTopicsOfBroker 只删其中该删的那种：
        //   · 这个 broker 上次上报过、这次不报了 ⇒ broker 上把 topic 删了 ⇒ 路由表里那条要删
        //     （不然控制台里是一条 0 队列的幽灵 topic）；
        //   · 这个 broker 从来没上报过 ⇒ topic 是直接发给 NameServer 建的 ⇒ 不许删
        //     （照旧"先整体清掉再重填"的话，broker 一重启这类 topic 的路由就没了，
        //      客户端一律 "No route for topic" —— 见 RouteInfoManager#syncTopicsOfBroker 的注释）。
        nameServerController.getRouteInfoManager().syncTopicsOfBroker(brokerName, topicConfigList);

        response.setBody(JsonCodec.encode(result));
        log.info("Broker registered: cluster={} brokerName={} brokerAddr={} brokerId={}",
                clusterName, brokerName, brokerAddr, brokerId);
        return response;
    }

    /**
     * Broker 注销。
     */
    private RemotingCommand handleUnregisterBroker(RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(RemotingSysResponseCode.SUCCESS);
        response.setOpaque(request.getOpaque());

        String clusterName = request.getExtField("clusterName");
        String brokerAddr = request.getExtField("brokerAddr");
        String brokerName = request.getExtField("brokerName");
        String brokerIdStr = request.getExtField("brokerId");
        if (clusterName == null || brokerAddr == null || brokerName == null || brokerIdStr == null) {
            response.setCode(RemotingSysResponseCode.SYSTEM_ERROR);
            response.setRemark("clusterName/brokerAddr/brokerName/brokerId required");
            return response;
        }

        nameServerController.getRouteInfoManager().unregisterBroker(
                clusterName, brokerAddr, brokerName, Long.parseLong(brokerIdStr));
        return response;
    }

    /**
     * 查询某 Topic 的路由。
     */
    private RemotingCommand handleGetRouteInfoByTopic(RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(RemotingSysResponseCode.SUCCESS);
        response.setOpaque(request.getOpaque());

        String topic = request.getExtField("topic");
        if (topic == null) {
            response.setCode(RemotingSysResponseCode.SYSTEM_ERROR);
            response.setRemark("topic is required");
            return response;
        }
        TopicRouteData data = nameServerController.getRouteInfoManager().pickupTopicRouteData(topic);
        if (data == null) {
            response.setCode(RemotingSysResponseCode.SYSTEM_ERROR);
            response.setRemark("topic " + topic + " not exist");
            return response;
        }
        response.setBody(JsonCodec.encode(data));
        return response;
    }

    /**
     * 查询集群所有 Broker 信息。
     */
    private RemotingCommand handleGetBrokerClusterInfo(RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(RemotingSysResponseCode.SUCCESS);
        response.setOpaque(request.getOpaque());

        ClusterInfo info = new ClusterInfo();
        info.setBrokerAddrTable(new java.util.HashMap<>(
                nameServerController.getRouteInfoManager().getBrokerAddrTable()));
        info.setClusterAddrTable(new java.util.HashMap<>(
                nameServerController.getRouteInfoManager().getClusterAddrTable()));
        response.setBody(JsonCodec.encode(info));
        return response;
    }

    /**
     * 查询所有 Topic 列表。
     */
    private RemotingCommand handleGetAllTopicList(RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(RemotingSysResponseCode.SUCCESS);
        response.setOpaque(request.getOpaque());

        TopicList body = new TopicList();
        body.setTopics(new ArrayList<>(nameServerController.getRouteInfoManager().getTopicQueueTable().keySet()));
        response.setBody(JsonCodec.encode(body));
        return response;
    }

    /**
     * 处理 UPDATE_AND_CREATE_TOPIC — 在 NameServer 侧建立 topicQueueTable 中的 Topic 入口.
     * <p>
     * 这里的口径是 "topicQueueTable 收到 topic → 所有已注册 broker 都覆盖一份 QueueData"。
     * <p>
     * 路由随 broker 重启存活的规则见 {@code RouteInfoManager#syncTopicsOfBroker}。
     */
    private RemotingCommand handleUpdateAndCreateTopic(RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(RemotingSysResponseCode.SUCCESS);
        response.setOpaque(request.getOpaque());

        String topic = request.getExtField("topic");
        String readNStr = request.getExtField("readQueueNums");
        String writeNStr = request.getExtField("writeQueueNums");
        if (topic == null) {
            response.setCode(RemotingSysResponseCode.SYSTEM_ERROR);
            response.setRemark("topic is required");
            return response;
        }
        int readN = readNStr == null ? 4 : Integer.parseInt(readNStr);
        int writeN = writeNStr == null ? 4 : Integer.parseInt(writeNStr);
        TopicConfig config = new TopicConfig(topic, readN, writeN, TopicConfig.PERM_READ_WRITE);

        // 把 Topic 关联到所有已注册 broker（同集群共享）
        java.util.Collection<BrokerData> brokers = nameServerController.getRouteInfoManager().getBrokerAddrTable().values();
        if (brokers.isEmpty()) {
            // NameServer 尚未收到 Broker 注册, 仍然记录 topic 但不绑 broker
            log.warn("UPDATE_AND_CREATE_TOPIC {} but no broker registered yet", topic);
        }
        for (BrokerData bd : brokers) {
            nameServerController.getRouteInfoManager().registerTopic(bd.getBrokerName(), config);
        }
        log.info("UPDATE_AND_CREATE_TOPIC: topic={} readN={} writeN={} brokers={}", topic, readN, writeN, brokers.size());
        return response;
    }

    /**
     * 删除 Topic 路由（只摘路由表，不动磁盘/CommitLog）。
     */
    private RemotingCommand handleDeleteTopic(RemotingCommand request) {
        RemotingCommand response = RemotingCommand.createResponseCommand(RemotingSysResponseCode.SUCCESS);
        response.setOpaque(request.getOpaque());
        String topic = request.getExtField("topic");
        if (topic == null || topic.trim().isEmpty()) {
            response.setCode(RemotingSysResponseCode.SYSTEM_ERROR);
            response.setRemark("topic is required");
            return response;
        }
        boolean removed = nameServerController.getRouteInfoManager().deleteTopic(topic.trim());
        if (!removed) {
            response.setCode(RemotingSysResponseCode.SYSTEM_ERROR);
            response.setRemark("topic not found: " + topic);
            return response;
        }
        log.info("DELETE_TOPIC: topic={}", topic);
        return response;
    }

    /**
     * 集群信息返回体。
     */
    public static class ClusterInfo implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        private java.util.HashMap<String, BrokerData> brokerAddrTable;
        private java.util.HashMap<String, java.util.Set<String>> clusterAddrTable;

        public java.util.HashMap<String, BrokerData> getBrokerAddrTable() { return brokerAddrTable; }
        public void setBrokerAddrTable(java.util.HashMap<String, BrokerData> brokerAddrTable) { this.brokerAddrTable = brokerAddrTable; }
        public java.util.HashMap<String, java.util.Set<String>> getClusterAddrTable() { return clusterAddrTable; }
        public void setClusterAddrTable(java.util.HashMap<String, java.util.Set<String>> clusterAddrTable) { this.clusterAddrTable = clusterAddrTable; }
    }

    public static class TopicList implements java.io.Serializable {
        private static final long serialVersionUID = 1L;
        private List<String> topics;

        public List<String> getTopics() { return topics; }
        public void setTopics(List<String> topics) { this.topics = topics; }
    }
}