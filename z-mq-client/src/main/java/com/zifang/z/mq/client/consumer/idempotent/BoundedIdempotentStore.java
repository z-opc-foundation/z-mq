package com.zifang.z.mq.client.consumer.idempotent;

import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 进程内有界幂等存储（{@link IdempotentStore} 的默认实现）.
 * <p>
 * 结构与 DLQ 的 deadLetteredKeys 同款：按访问顺序淘汰最久没被提到的键的 LRU，
 * 容量有界（默认 {@value #DEFAULT_MAX_ENTRIES} 条），不随运行时间无界增长。
 * 过期即视为没消费过（惰性清除：命中时判过期，容量裁剪时顺带清理）。
 * <p>
 * 边界实话：这份账只活在进程内，重启即清零 ⇒ 重启后短时间内同一业务键可能被重复消费。
 * 终局口径是业务方提供落库实现（幂等表 + 唯一索引），进程内这份只兜「没配落库」的场景 ——
 * 宁可重复消费，也不许因判重存储把消息吞掉。
 * <p>
 * 并发口径：读多写少，用 {@link #lruLock} 串行化 LRU 结构变更（LinkedHashMap 非线程安全），
 * 命中/插入全部走同一把锁 —— 判重键写入频率低（每键仅首次），锁开销可接受。
 */
public class BoundedIdempotentStore implements IdempotentStore {

    /** 默认最大记账条数。 */
    public static final int DEFAULT_MAX_ENTRIES = 65536;

    /** 默认记账有效期：24h，与 DLQ 保留期同量级。 */
    public static final long DEFAULT_EXPIRE_MILLIS = 24 * 60 * 60 * 1000L;

    private final int maxEntries;

    /** 记账结构：key → 过期时刻（毫秒），按访问顺序排序。 */
    private final LinkedHashMap<String, Long> entries = new LinkedHashMap<>(
            DEFAULT_MAX_ENTRIES * 4 / 3 + 1, 0.75f, true);

    /** 结构锁：LinkedHashMap 非线程安全，全部读写串行化。 */
    private final Object lruLock = new Object();

    /** 统计：累计放行（首次）数。 */
    private final AtomicLong totalFirstSeen = new AtomicLong(0);

    /** 统计：累计拦截（重复）数。 */
    private final AtomicLong totalDuplicates = new AtomicLong(0);

    /** 统计：累计过期清理数。 */
    private final AtomicLong totalExpired = new AtomicLong(0);

    public BoundedIdempotentStore() {
        this(DEFAULT_MAX_ENTRIES);
    }

    public BoundedIdempotentStore(int maxEntries) {
        if (maxEntries <= 0) {
            throw new IllegalArgumentException("maxEntries must be positive: " + maxEntries);
        }
        this.maxEntries = maxEntries;
    }

    @Override
    public boolean putIfAbsent(String key, long expireMillis) {
        if (key == null || key.isEmpty() || expireMillis <= 0) {
            // 判不了重的键一律放行 —— 与 DLQ 记账同口径：宁可重复，不许吞。
            return true;
        }
        long now = System.currentTimeMillis();
        synchronized (lruLock) {
            Long expireAt = entries.get(key);
            if (expireAt != null) {
                if (expireAt > now) {
                    totalDuplicates.incrementAndGet();
                    return false;
                }
                // 已过期 = 没消费过，删掉旧账走首次流程
                entries.remove(key);
                totalExpired.incrementAndGet();
            }
            entries.put(key, now + expireMillis);
            // 超容量裁剪最老（访问序）的条目；被裁掉的键之后若再来，视为首次（可能重复消费，安全）
            while (entries.size() > maxEntries) {
                Iterator<Map.Entry<String, Long>> it = entries.entrySet().iterator();
                if (!it.hasNext()) {
                    break;
                }
                Map.Entry<String, Long> eldest = it.next();
                it.remove();
                if (eldest.getValue() > now) {
                    totalExpired.incrementAndGet();
                }
            }
        }
        totalFirstSeen.incrementAndGet();
        return true;
    }

    @Override
    public void remove(String key) {
        if (key == null || key.isEmpty()) {
            return;
        }
        synchronized (lruLock) {
            entries.remove(key);
        }
    }

    @Override
    public long size() {
        synchronized (lruLock) {
            return entries.size();
        }
    }

    @Override
    public void clear() {
        synchronized (lruLock) {
            entries.clear();
        }
        totalFirstSeen.set(0);
        totalDuplicates.set(0);
        totalExpired.set(0);
    }

    /** 累计首次放行数（观测用）。 */
    public long getTotalFirstSeen() {
        return totalFirstSeen.get();
    }

    /** 累计重复拦截数（观测用）。 */
    public long getTotalDuplicates() {
        return totalDuplicates.get();
    }

    /** 累计过期清理数（观测用）。 */
    public long getTotalExpired() {
        return totalExpired.get();
    }

    /**
     * 默认键生成：{@code topic + '@' + tag + '#' + msgId}（段前缀自定界，不同 topic/tag/msgId
     * 的任何组合都不会和另一组撞成同一个串）。
     * <p>
     * msgId 认不出（空）时返回 null —— 调用方对 null 一律放行。
     */
    public static String defaultKeyOf(String topic, String tag, String msgId) {
        if (topic == null || topic.isEmpty() || msgId == null || msgId.isEmpty()) {
            return null;
        }
        return topic + "@" + (tag == null ? "" : tag) + "#" + msgId;
    }
}
