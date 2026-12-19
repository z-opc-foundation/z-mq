package com.zifang.z.mq.client;

import com.zifang.util.core.lang.StringUtil;
import com.zifang.z.mq.common.BrokerData;
import com.zifang.z.mq.common.TopicRouteData;
import com.zifang.z.mq.common.util.JsonCodec;
import com.zifang.z.mq.remoting.netty.RemotingSysResponseCode;
import com.zifang.z.mq.remoting.protocol.RemotingCommand;
import com.zifang.z.mq.remoting.protocol.RequestCode;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 客户端侧的管理类请求（Topic 建删查、路由读取）封装.
 * <p>
 * 放在 client 模块，是为了让上层（例如 Starter 的 Kafka 网关远程后端）复用同一套
 * nameserver / broker 协议，而不必在业务模块里散落请求码字面量。
 */
public final class AdminRequests {

    private static final long ADMIN_RPC_TIMEOUT_MILLIS = 5000L;

    private AdminRequests() {
    }

    /**
     * 在 NameServer 上创建 Topic（读写队列数相同），失败返回 false.
     */
    public static boolean createTopic(MQClientInstance instance, String namesrvAddr,
                                      String topic, int queueNums) {
        if (instance == null || isBlank(namesrvAddr) || isBlank(topic)) {
            return false;
        }
        int n = Math.max(1, queueNums);
        try {
            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.UPDATE_AND_CREATE_TOPIC);
            request.addExtField("topic", topic);
            request.addExtField("readQueueNums", String.valueOf(n));
            request.addExtField("writeQueueNums", String.valueOf(n));
            RemotingCommand response = instance.invokeSync(namesrvAddr, request, ADMIN_RPC_TIMEOUT_MILLIS);
            instance.updateTopicRouteData(topic, null);
            return response != null && response.getCode() == RemotingSysResponseCode.SUCCESS;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 删除 Topic：先通知持有该 Topic 的 Broker 摘掉配置（best effort），再删 NameServer 路由.
     */
    public static boolean deleteTopic(MQClientInstance instance, String namesrvAddr, String topic) {
        if (instance == null || isBlank(namesrvAddr) || isBlank(topic)) {
            return false;
        }
        TopicRouteData route = getRoute(instance, topic);
        if (route != null && route.getBrokerDatas() != null) {
            for (BrokerData bd : route.getBrokerDatas()) {
                String addr = bd.selectBrokerAddr();
                if (addr == null) {
                    continue;
                }
                try {
                    RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.DELETE_TOPIC);
                    request.addExtField("topic", topic);
                    instance.invokeSync(addr, request, ADMIN_RPC_TIMEOUT_MILLIS);
                } catch (Exception ignore) {
                    // broker 侧删除是 best effort，路由删除才是本方法的判据
                }
            }
        }
        try {
            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.DELETE_TOPIC);
            request.addExtField("topic", topic);
            RemotingCommand response = instance.invokeSync(namesrvAddr, request, ADMIN_RPC_TIMEOUT_MILLIS);
            instance.updateTopicRouteData(topic, null);
            return response != null && response.getCode() == RemotingSysResponseCode.SUCCESS;
        } catch (Exception e) {
            return false;
        }
    }

    /**
     * 查询 NameServer 上全部 Topic 名称；失败返回空列表.
     */
    public static List<String> listTopics(MQClientInstance instance, String namesrvAddr) {
        if (instance == null || isBlank(namesrvAddr)) {
            return Collections.emptyList();
        }
        try {
            RemotingCommand request = RemotingCommand.createRequestCommand(RequestCode.GET_ALL_TOPIC_LIST);
            RemotingCommand response = instance.invokeSync(namesrvAddr, request, ADMIN_RPC_TIMEOUT_MILLIS);
            if (response == null || response.getCode() != RemotingSysResponseCode.SUCCESS
                    || response.getBody() == null || response.getBody().length == 0) {
                return Collections.emptyList();
            }
            TopicListResult body = JsonCodec.decode(response.getBody(), TopicListResult.class);
            if (body == null || body.getTopics() == null) {
                return Collections.emptyList();
            }
            return new ArrayList<>(body.getTopics());
        } catch (Exception e) {
            return Collections.emptyList();
        }
    }

    /**
     * 查询 Topic 路由；本地未命中会回源 NameServer.
     */
    public static TopicRouteData getRoute(MQClientInstance instance, String topic) {
        if (instance == null || isBlank(topic)) {
            return null;
        }
        TopicRouteData route = instance.getTopicRouteData(topic);
        if (route == null) {
            // 缓存里可能残留旧值（例如 Topic 刚被重建），强刷一次
            instance.updateTopicRouteData(topic, null);
            route = instance.getTopicRouteData(topic);
        }
        return route;
    }

    /**
     * 选择路由中的 Master Broker 地址；没有可用地址返回 null.
     */
    public static String selectMasterBrokerAddr(TopicRouteData route) {
        if (route == null || route.getBrokerDatas() == null) {
            return null;
        }
        for (BrokerData bd : route.getBrokerDatas()) {
            String addr = bd.selectBrokerAddr();
            if (addr != null && !addr.isEmpty()) {
                return addr;
            }
        }
        return null;
    }

    private static boolean isBlank(String s) {
        return StringUtil.isBlank(s);
    }

    /** NameServer GET_ALL_TOPIC_LIST 响应体. */
    public static class TopicListResult {
        private List<String> topics;

        public List<String> getTopics() {
            return topics;
        }

        public void setTopics(List<String> topics) {
            this.topics = topics;
        }
    }
}
