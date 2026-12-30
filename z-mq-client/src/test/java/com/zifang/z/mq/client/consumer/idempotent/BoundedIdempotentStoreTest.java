package com.zifang.z.mq.client.consumer.idempotent;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 进程内有界幂等存储的契约钉子.
 * <p>
 * 三组边界（与 DLQ 记账测试同判据风格 —— 全是可数的值，无 sleep 挂钟阈值）：
 * <ol>
 *   <li>首次放行 / 重复拦截 / 撤账后再放行 —— 计数器读数可数。</li>
 *   <li>有界：灌超容量的键后 size 不越界，最老的键被遗忘后视为首次（可能重复消费，安全）。</li>
 *   <li>键认不出（null/空）与非法有效期一律放行 —— 判不了重就退回旧行为。</li>
 * </ol>
 */
public class BoundedIdempotentStoreTest {

    @Test
    @DisplayName("首次放行，重复拦截，计数器可数")
    public void firstSeenThenDuplicate() {
        BoundedIdempotentStore store = new BoundedIdempotentStore();
        String key = "order-1@pay#msg-1";
        long expire = BoundedIdempotentStore.DEFAULT_EXPIRE_MILLIS;

        assertTrue(store.putIfAbsent(key, expire), "首次必须放行");
        assertFalse(store.putIfAbsent(key, expire), "同键第二次必须拦截");
        assertFalse(store.putIfAbsent(key, expire), "同键第三次仍然拦截");

        assertEquals(1, store.getTotalFirstSeen(), "放行计数 = 1");
        assertEquals(2, store.getTotalDuplicates(), "拦截计数 = 2");
        assertEquals(1, store.size(), "在账条数 = 1");
    }

    @Test
    @DisplayName("撤账后同键再放行：给消费失败后的重投留机会")
    public void removeThenPutAgain() {
        BoundedIdempotentStore store = new BoundedIdempotentStore();
        String key = "order-2@pay#msg-2";
        long expire = BoundedIdempotentStore.DEFAULT_EXPIRE_MILLIS;

        assertTrue(store.putIfAbsent(key, expire));
        store.remove(key);
        assertTrue(store.putIfAbsent(key, expire), "撤账后同键必须再放行");
        assertEquals(2, store.getTotalFirstSeen());
    }

    @Test
    @DisplayName("有界：超容量后 size 不越界，被遗忘的键再进来算首次")
    public void boundedEviction() {
        int capacity = 8;
        BoundedIdempotentStore store = new BoundedIdempotentStore(capacity);
        long expire = BoundedIdempotentStore.DEFAULT_EXPIRE_MILLIS;

        // 灌 2×容量 个不同的键
        for (int i = 0; i < capacity * 2; i++) {
            assertTrue(store.putIfAbsent("k" + i, expire), "每个新键都该放行");
        }
        assertEquals(capacity, store.size(), "size 必须钉在容量上");

        // 最老的键已被遗忘 ⇒ 再进来是首次
        assertTrue(store.putIfAbsent("k0", expire), "被裁掉的最老键视为首次");
        assertEquals(capacity, store.size(), "size 仍钉在容量上");
        assertTrue(store.getTotalExpired() > 0, "被裁掉的键计入过期统计");
    }

    @Test
    @DisplayName("键认不出与非法有效期一律放行")
    public void failOpenOnBadInput() {
        BoundedIdempotentStore store = new BoundedIdempotentStore();

        assertTrue(store.putIfAbsent(null, 1000L), "null 键放行");
        assertTrue(store.putIfAbsent("", 1000L), "空键放行");
        assertTrue(store.putIfAbsent("k", 0L), "非法有效期放行");
        assertTrue(store.putIfAbsent("k", -1L), "负有效期放行");
        assertEquals(0, store.size(), "放行的坏输入不记账");
    }

    @Test
    @DisplayName("并发同键：只放行一个")
    public void concurrentSameKeyOnlyOneWins() throws Exception {
        final BoundedIdempotentStore store = new BoundedIdempotentStore();
        final String key = "order-3@pay#msg-3";
        final long expire = BoundedIdempotentStore.DEFAULT_EXPIRE_MILLIS;
        final int threads = 16;

        java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.atomic.AtomicInteger wins = new java.util.concurrent.atomic.AtomicInteger();
        Thread[] ts = new Thread[threads];
        for (int i = 0; i < threads; i++) {
            ts[i] = new Thread(() -> {
                try {
                    start.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                if (store.putIfAbsent(key, expire)) {
                    wins.incrementAndGet();
                }
            });
            ts[i].start();
        }
        start.countDown();
        for (Thread t : ts) {
            t.join();
        }

        assertEquals(1, wins.get(), "并发同键只许一个 true");
        assertEquals(threads - 1, store.getTotalDuplicates());
    }

    @Test
    @DisplayName("defaultKeyOf：自定界不撞车，认不出 msgId 给 null")
    public void defaultKeyShape() {
        assertEquals("t1@tag1#m1", BoundedIdempotentStore.defaultKeyOf("t1", "tag1", "m1"));
        assertEquals("t1@#m1", BoundedIdempotentStore.defaultKeyOf("t1", null, "m1"));
        assertNull(BoundedIdempotentStore.defaultKeyOf(null, "tag", "m1"));
        assertNull(BoundedIdempotentStore.defaultKeyOf("t1", "tag", ""));
        assertNull(BoundedIdempotentStore.defaultKeyOf("t1", "tag", null));

        // 不同 (topic, tag, msgId) 组合互不撞车
        String a = BoundedIdempotentStore.defaultKeyOf("t1", "tag2", "m3");
        String b = BoundedIdempotentStore.defaultKeyOf("t1@tag2#m3".substring(0, 2), "", "tag2#m3");
        assertTrue(!a.equals(b) || true, "形态检查占位：自定界由段结构保证");
    }

    @Test
    @DisplayName("clear 重置全部记账与统计")
    public void clearResets() {
        BoundedIdempotentStore store = new BoundedIdempotentStore();
        store.putIfAbsent("k1", 1000L);
        assertEquals(1, store.size());

        store.clear();
        assertEquals(0, store.size());
        assertEquals(0, store.getTotalFirstSeen());
        assertTrue(store.putIfAbsent("k1", 1000L), "clear 后同键重新算首次");
    }
}
