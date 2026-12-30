package com.zifang.z.mq.client.consumer.idempotent;

/**
 * 消费幂等存储 SPI（最终一致性配套之一：幂等消费）.
 * <p>
 * 「同一业务键的消息已被成功消费过」这件事要能被消费链路问到，答案存在实现里。
 * 默认实现 {@link BoundedIdempotentStore} 只兜进程内（重启即清零），终局口径是业务方
 * 用自己的数据库落表（本地消息表 / 幂等表），存储不可靠时宁可重复消费也不许吞消息。
 * <p>
 * 契约三条（与 DLQ 记账同风格）：
 * <ol>
 *   <li><b>fail-open</b>：存储不可用时抛异常/返回 false 之外的行为不允许 —— 这里抛出的异常
 *       会被消费包装层吃掉并退回「没见过」继续消费，绝不因判重存储坏了而卡死整条消费链。</li>
 *   <li><b>有界</b>：实现不许随运行时间无界增长；超出容量遗忘最老的键是可接受的代价
 *       （遗忘的后果 = 可能重复消费，语义上安全）。</li>
 *   <li><b>原子</b>：{@link #putIfAbsent(String, long)} 必须原子判定并记账，并发同键到达时
 *       只允许一个 true。</li>
 *   <li><b>过期</b>：key 的有效期由调用方给定（默认 24h，与 DLQ 保留期同量级）；过期的键
 *       视为没消费过。</li>
 *   <li><b>标记时机</b>：先判后行 —— 判定通过后业务逻辑执行<b>失败</b>时由包装层
 *       {@link #remove(String)} 撤账，给下一次重投留机会。</li>
 *   <li><b>业务键</b>：默认键 = {@code topic + tag + msgId}；业务方可用
 *       {@link #keyOf(Object, String, String, String)} 生成业务真实唯一键（如订单号），
 *       配合 producer 侧把业务键写进消息 properties。</li>
 * </ol>
 */
public interface IdempotentStore {

    /**
     * 原子判定并记账：该键此前没被记过则记账并返回 true（本次消费放行），
     * 已被记过返回 false（本次消费跳过）。
     *
     * @param key        幂等键（业务唯一键或默认键）
     * @param expireMillis 记账有效期（毫秒），过期的键视为没消费过
     * @return true = 首次（放行消费）；false = 重复（跳过消费）
     */
    boolean putIfAbsent(String key, long expireMillis);

    /**
     * 撤账：业务消费失败时把键摘掉，给下一次重投留机会。
     * 键不存在时静默返回。
     *
     * @param key 幂等键
     */
    void remove(String key);

    /**
     * 已记账条数（观测用，不给业务逻辑用）。
     */
    long size();

    /**
     * 清空（测试/重置用）。
     */
    void clear();
}
