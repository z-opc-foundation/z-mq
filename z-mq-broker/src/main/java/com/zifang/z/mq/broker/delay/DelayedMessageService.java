package com.zifang.z.mq.broker.delay;

import com.zifang.z.mq.broker.BrokerController;
import com.zifang.z.mq.broker.longpoll.PullRequestHoldService;
import com.zifang.z.mq.broker.metrics.BrokerMetrics;
import com.zifang.z.mq.common.message.MessageExt;
import com.zifang.z.mq.store.MessageExtBrokerInner;
import com.zifang.z.mq.store.PutMessageResult;
import com.zifang.z.mq.store.log.CommitLog;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 延迟消息投递服务（对标 RocketMQ ScheduleMessageService 的 broker 侧接线）：
 * <ul>
 *   <li>发送路径带 {@code DELAY} 属性（{@link com.zifang.z.mq.common.message.Message#setDelayTimeLevel}）
 *       时，{@code SendMessageProcessor} 把消息改写进内部 {@link #SCHEDULE_TOPIC}（对消费者不可见），
 *       再交给 {@link ScheduleMessageService} 按级别排队；</li>
 *   <li>到期回调把消息按原 topic + 原 queueId 重新写回 CommitLog，并唤醒该队列的长轮询；</li>
 *   <li>调度前先落盘：broker 重启时 {@link #recover()} 扫 {@link #SCHEDULE_TOPIC} 重建 DelayQueue
 *       （未到期的按剩余时间排队，已过期的立即重投）。</li>
 * </ul>
 * 延迟消息记录在重投后仍留在 {@link #SCHEDULE_TOPIC} 里（与 RocketMQ 一致），恢复扫描只在初始化时跑一次。
 */
public class DelayedMessageService implements ScheduleMessageService.DelayedMessageListener {

    private static final Logger log = LogManager.getLogger(DelayedMessageService.class);

    public static final String SCHEDULE_TOPIC = "RMQ_SYS_SCHEDULE_TOPIC";
    public static final int SCHEDULE_QUEUE_ID = 0;

    /** 消息自带的延迟级别属性（与 {@code Message#getDelayTimeLevel} 同一个 key）。 */
    public static final String PROP_DELAY = "DELAY";
    /** 内部属性：投递目标 topic。 */
    public static final String PROP_REAL_TOPIC = "REAL_TOPIC";
    /** 内部属性：投递目标 queueId。 */
    public static final String PROP_REAL_QUEUE_ID = "REAL_QUEUE_ID";
    /** 内部属性：到期时间戳（epoch ms）。 */
    public static final String PROP_EXPIRE_AT = "DELAY_EXPIRE_AT";
    /** 内部属性：投递完成标记（写到调度 topic 的墓碑记录）。 */
    public static final String PROP_DELIVERY_MARKER = "DELIVERY_MARKER";
    /** 内部属性：墓碑记录指向的原始调度记录 msgId。 */
    public static final String PROP_REF_MSG_ID = "REF_MSG_ID";

    static final int SCAN_BATCH = 100_000;

    private final BrokerController brokerController;
    private final ScheduleMessageService scheduleMessageService;

    public DelayedMessageService(BrokerController brokerController,
                                 ScheduleMessageService scheduleMessageService) {
        this.brokerController = brokerController;
        this.scheduleMessageService = scheduleMessageService;
    }

    /**
     * 发送路径入口：把一条带 delayLevel 的消息落进调度 topic 并排进 DelayQueue。
     *
     * @param inbound    已解码的原始消息（topic/queueId 是业务目标）
     * @param delayLevel 1..levelCount
     * @throws IllegalArgumentException 级别越界
     */
    public void schedule(MessageExt inbound, int delayLevel) throws IllegalArgumentException {
        if (delayLevel < 1 || delayLevel > scheduleMessageService.getLevelCount()) {
            throw new IllegalArgumentException(
                    "delayLevel must be 1.." + scheduleMessageService.getLevelCount() + ", got " + delayLevel);
        }
        CommitLog commitLog = brokerController.getCommitLog();
        if (commitLog == null) {
            throw new IllegalStateException("commitLog not initialized");
        }
        String msgId = inbound.getMsgId();
        if (msgId == null || msgId.isEmpty()) {
            msgId = "DLY-" + inbound.getTopic() + "-" + System.nanoTime();
        }
        long expireAt = System.currentTimeMillis() + scheduleMessageService.getDelayMillis(delayLevel);
        MessageExtBrokerInner stored = toStoredCopy(inbound, msgId, expireAt);
        PutMessageResult result = commitLog.putMessage(stored);
        if (!result.isOk() && !isAppendedToStore(result)) {
            throw new IllegalStateException("put delayed message failed: " + result.getPutMessageStatus());
        }
        scheduleMessageService.scheduleWithRemainingDelay(
                delayLevel, expireAt - System.currentTimeMillis(), msgId, stored);
        log.debug("delayed message scheduled: level={} msgId={} topic={} queueId={} expireAt={}",
                delayLevel, msgId, inbound.getTopic(), inbound.getQueueId(), expireAt);
    }

    /**
     * 重启恢复：扫调度 topic，未到期的按剩余时间排队，已过期的立即重投。
     *
     * @return 恢复的延迟消息条数
     */
    public int recover() {
        CommitLog commitLog = brokerController.getCommitLog();
        if (commitLog == null) {
            return 0;
        }
        List<MessageExt> records = commitLog.pullMessage(SCHEDULE_TOPIC, SCHEDULE_QUEUE_ID, 0L, SCAN_BATCH);
        List<MessageExt> pending = new java.util.ArrayList<MessageExt>();
        java.util.Set<String> deliveredMsgIds = new java.util.HashSet<String>();
        for (MessageExt record : records) {
            if (record == null) {
                continue;
            }
            if (record.getProperty(PROP_DELIVERY_MARKER) != null) {
                String ref = record.getProperty(PROP_REF_MSG_ID);
                if (ref != null) {
                    deliveredMsgIds.add(ref);
                }
                continue;
            }
            pending.add(record);
        }
        int recovered = 0;
        long now = System.currentTimeMillis();
        for (MessageExt record : pending) {
            if (record.getMsgId() != null && deliveredMsgIds.contains(record.getMsgId())) {
                continue;
            }
            String realTopic = record.getProperty(PROP_REAL_TOPIC);
            String expireAtStr = record.getProperty(PROP_EXPIRE_AT);
            if (realTopic == null || expireAtStr == null) {
                log.warn("delayed record without REAL_TOPIC/DELAY_EXPIRE_AT skipped: msgId={}", record.getMsgId());
                continue;
            }
            long expireAt;
            try {
                expireAt = Long.parseLong(expireAtStr);
            } catch (NumberFormatException e) {
                log.warn("delayed record with invalid DELAY_EXPIRE_AT skipped: msgId={} value={}",
                        record.getMsgId(), expireAtStr);
                continue;
            }
            String msgId = record.getMsgId() != null ? record.getMsgId() : "DLY-" + realTopic + "-" + recovered;
            long remaining = expireAt - now;
            if (remaining <= 0L) {
                deliver(record);
            } else {
                int level = parseLevel(record.getProperty(PROP_DELAY));
                scheduleMessageService.scheduleWithRemainingDelay(level, remaining, msgId, record);
            }
            recovered++;
        }
        if (recovered > 0) {
            log.info("Delayed message state recovered from {}: {} message(s)", SCHEDULE_TOPIC, recovered);
        }
        return recovered;
    }

    @Override
    public void onExpired(String key, Object payload) {
        if (!(payload instanceof MessageExt)) {
            log.warn("delayed message payload is not a MessageExt: key={}", key);
            return;
        }
        deliver((MessageExt) payload);
    }

    private void deliver(MessageExt stored) {
        CommitLog commitLog = brokerController.getCommitLog();
        if (commitLog == null) {
            log.error("cannot deliver delayed message without commitLog: msgId={}", stored.getMsgId());
            return;
        }
        String realTopic = stored.getProperty(PROP_REAL_TOPIC);
        if (realTopic == null || realTopic.isEmpty()) {
            log.warn("delayed message missing REAL_TOPIC, dropped: msgId={}", stored.getMsgId());
            return;
        }
        int realQueueId = parseQueueId(stored.getProperty(PROP_REAL_QUEUE_ID));
        MessageExtBrokerInner inner = toDeliverCopy(stored, realTopic, realQueueId);
        PutMessageResult result = commitLog.putMessage(inner);
        if (!result.isOk() && !isAppendedToStore(result)) {
            log.error("delayed message re-delivery failed: msgId={} topic={} queueId={} status={}",
                    stored.getMsgId(), realTopic, realQueueId, result.getPutMessageStatus());
            return;
        }
        BrokerMetrics.getInstance().recordSendMessage(realTopic);
        markDelivered(commitLog, stored.getMsgId());
        PullRequestHoldService holdService = brokerController.getPullRequestHoldService();
        if (holdService != null) {
            holdService.notifyMessageArrived(realTopic, realQueueId);
        }
        log.debug("delayed message delivered: msgId={} -> {}@{}", stored.getMsgId(), realTopic, realQueueId);
    }

    /** 投递成功后写一条墓碑记录，重启恢复时据此跳过已投递的调度记录。 */
    private void markDelivered(CommitLog commitLog, String msgId) {
        if (msgId == null || msgId.isEmpty()) {
            return;
        }
        try {
            MessageExtBrokerInner marker = new MessageExtBrokerInner();
            marker.setTopic(SCHEDULE_TOPIC);
            marker.setQueueId(SCHEDULE_QUEUE_ID);
            marker.setBody(new byte[0]);
            marker.putProperty(PROP_DELIVERY_MARKER, "1");
            marker.putProperty(PROP_REF_MSG_ID, msgId);
            marker.setPropertiesString(renderProperties(marker.getProperties()));
            PutMessageResult result = commitLog.putMessage(marker);
            if (!result.isOk() && !isAppendedToStore(result)) {
                log.warn("write delivery marker failed: msgId={} status={}", msgId, result.getPutMessageStatus());
            }
        } catch (Exception e) {
            log.warn("write delivery marker failed: msgId={} err={}", msgId, e.toString());
        }
    }

    private MessageExtBrokerInner toStoredCopy(MessageExt src, String msgId, long expireAt) {
        MessageExtBrokerInner dst = new MessageExtBrokerInner();
        copyCommonFields(src, dst);
        dst.setMsgId(msgId);
        dst.setTopic(SCHEDULE_TOPIC);
        dst.setQueueId(SCHEDULE_QUEUE_ID);
        dst.putProperty(PROP_REAL_TOPIC, src.getTopic());
        dst.putProperty(PROP_REAL_QUEUE_ID, String.valueOf(src.getQueueId()));
        dst.putProperty(PROP_EXPIRE_AT, String.valueOf(expireAt));
        dst.setPropertiesString(renderProperties(dst.getProperties()));
        return dst;
    }

    private MessageExtBrokerInner toDeliverCopy(MessageExt stored, String realTopic, int realQueueId) {
        MessageExtBrokerInner dst = new MessageExtBrokerInner();
        copyCommonFields(stored, dst);
        Map<String, String> props = new HashMap<String, String>();
        if (stored.getProperties() != null) {
            props.putAll(stored.getProperties());
        }
        props.remove(PROP_REAL_TOPIC);
        props.remove(PROP_REAL_QUEUE_ID);
        props.remove(PROP_EXPIRE_AT);
        dst.setTopic(realTopic);
        dst.setQueueId(realQueueId);
        dst.setProperties(props);
        dst.setPropertiesString(renderProperties(props));
        return dst;
    }

    private static void copyCommonFields(MessageExt src, MessageExtBrokerInner dst) {
        dst.setTags(src.getTags());
        dst.setKeys(src.getKeys());
        dst.setBody(src.getBody());
        dst.setFlag(src.getFlag());
        dst.setProperties(src.getProperties() == null
                ? new HashMap<String, String>() : new HashMap<String, String>(src.getProperties()));
        dst.setBornTimestamp(src.getBornTimestamp());
        dst.setReconsumeTimes(src.getReconsumeTimes());
    }

    private static String renderProperties(Map<String, String> props) {
        StringBuilder sb = new StringBuilder();
        if (props != null) {
            for (Map.Entry<String, String> e : props.entrySet()) {
                sb.append(e.getKey()).append('=').append(e.getValue()).append('\n');
            }
        }
        return sb.toString();
    }

    private int parseLevel(String raw) {
        int levelCount = scheduleMessageService.getLevelCount();
        if (raw == null) {
            return 1;
        }
        try {
            int level = Integer.parseInt(raw.trim());
            if (level < 1 || level > levelCount) {
                return 1;
            }
            return level;
        } catch (NumberFormatException e) {
            return 1;
        }
    }

    private static int parseQueueId(String raw) {
        if (raw == null) {
            return 0;
        }
        try {
            return Integer.parseInt(raw.trim());
        } catch (NumberFormatException e) {
            return 0;
        }
    }

    private static boolean isAppendedToStore(PutMessageResult result) {
        return result != null && result.getAppendMessageResult() != null
                && result.getAppendMessageResult().getStatus()
                == com.zifang.z.mq.store.AppendMessageResult.AppendMessageStatus.PUT_OK;
    }
}
