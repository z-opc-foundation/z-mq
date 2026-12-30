package com.zifang.z.mq.spring.autoconfigure;

import com.zifang.z.mq.client.consumer.idempotent.BoundedIdempotentStore;
import com.zifang.z.mq.client.consumer.idempotent.IdempotentStore;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 幂等包装层契约钉子（不起 broker、不起 Spring 上下文）.
 * <p>
 * 包装层的判定顺序是「先判后行，失败撤账」—— 这里用真实的 {@link BoundedIdempotentStore}
 * 把这段流程钉住：模拟消费回调成功（账留下 → 第二次跳过）与失败（账撤掉 → 重投再放行）两条路。
 */
public class IdempotentWrapperContractTest {

    @Test
    @DisplayName("成功路径：同 msgId 第二次被拦截")
    public void successPathSkipsDuplicate() {
        IdempotentStore store = new BoundedIdempotentStore(1024);
        String key = BoundedIdempotentStore.defaultKeyOf("order-events", null, "msg-1");
        long expire = BoundedIdempotentStore.DEFAULT_EXPIRE_MILLIS;

        assertTrue(key != null && !key.isEmpty(), "默认键可生成");

        // 第一次：放行（业务成功，账留下）
        assertTrue(store.putIfAbsent(key, expire));
        // 第二次：同键拦截
        assertFalse(store.putIfAbsent(key, expire), "重复消息必须被拦");
    }

    @Test
    @DisplayName("失败路径：撤账后重投再放行")
    public void failurePathRemovesKeyForRedelivery() {
        IdempotentStore store = new BoundedIdempotentStore(1024);
        String key = BoundedIdempotentStore.defaultKeyOf("order-events", null, "msg-2");
        long expire = BoundedIdempotentStore.DEFAULT_EXPIRE_MILLIS;

        assertTrue(store.putIfAbsent(key, expire));
        // 模拟消费失败：包装层撤账
        store.remove(key);
        // 重投：再放行
        assertTrue(store.putIfAbsent(key, expire), "撤账后重投必须再放行");
    }

    @Test
    @DisplayName("键认不出时放行：fail-open 不吞消息")
    public void failOpenWhenKeyUnavailable() {
        IdempotentStore store = new BoundedIdempotentStore(1024);
        // msgId 认不出 → defaultKeyOf 给 null → 包装层直接放行
        assertNull(BoundedIdempotentStore.defaultKeyOf("t", null, null));

        // null 键放行且不记账
        assertTrue(store.putIfAbsent(null, expire()));
        assertEquals(0, store.size());
    }

    private static long expire() {
        return BoundedIdempotentStore.DEFAULT_EXPIRE_MILLIS;
    }

    private static void assertNull(Object o) {
        assertTrue(o == null, "expected null");
    }
}
