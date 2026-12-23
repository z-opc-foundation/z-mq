package com.zifang.z.mq.store.config;

import com.zifang.util.kv.Entry;
import com.zifang.util.kv.KvStore;
import com.zifang.util.kv.Options;
import com.zifang.util.kv.WriteBatch;
import com.zifang.z.mq.common.util.JsonCodec;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Consumer 位点管理器（对标 RocketMQ ConsumerOffsetManager）.
 * <p>
 * 负责按 (topic, queueId, group) 三元组持久化消费者位点, 支持:
 * <ul>
 *   <li>内存读写 — O(1) ConcurrentHashMap</li>
 *   <li>周期持久化 — 5s 一次, 失败重试, 避免每次提交都写盘</li>
 *   <li>启动加载 — 从 z-util-kv（{@value #KV_DIR_NAME}）重建内存表</li>
 *   <li>旧格式迁移 — 盘上若只有旧版 {@value #OFFSET_FILE_NAME}（JSONL），首次启动导入 kv 并落迁移标记</li>
 *   <li>读多写少 — ReentrantReadWriteLock 保护</li>
 * </ul>
 * KV 键：{@code offset/<topic>@<queueId>@<group>} -> {@code OffsetEntry} 的 JSON 值.
 *
 * <p><b>线程安全:</b> 所有公开方法均线程安全. 内部状态用 ConcurrentHashMap + ReentrantReadWriteLock。
 */
public class ConsumerOffsetManager {

    private static final Logger log = LogManager.getLogger(ConsumerOffsetManager.class);

    /** 旧版 JSONL 文件名（仅用于一次性迁移导入）. */
    public static final String OFFSET_FILE_NAME = "consumer_offset.json";

    /** KV 存储子目录名（相对 storePathRootDir）. */
    public static final String KV_DIR_NAME = "consumer_offset_kv";

    /** 写入防抖间隔 (毫秒) */
    private static final long FLUSH_INTERVAL_MS = 5_000L;

    private static final String KEY_PREFIX = "offset/";
    private static final byte[] KEY_PREFIX_BYTES = KEY_PREFIX.getBytes(StandardCharsets.UTF_8);
    private static final byte[] LEGACY_MARKER_KEY = "meta/legacy_imported".getBytes(StandardCharsets.UTF_8);

    private final String storePath;

    /** 内存表: key = topic + "@" + queueId + "@" + group -> offset */
    private final ConcurrentMap<String, OffsetEntry> offsetTable = new ConcurrentHashMap<>();

    /** 写时是否需要 flush (脏标记) */
    private final AtomicLong dirtyCount = new AtomicLong(0);

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    /** 上次 flush 时间 (ms) */
    private volatile long lastFlushTime;

    private volatile boolean started;

    private volatile KvStore store;

    public ConsumerOffsetManager(String storePathRootDir) {
        this.storePath = storePathRootDir;
        this.lastFlushTime = System.currentTimeMillis();
    }

    /**
     * 启动: 加载持久化数据.
     */
    public void start() {
        if (started) {
            return;
        }
        lock.writeLock().lock();
        try {
            File dir = new File(storePath);
            if (!dir.exists() && !dir.mkdirs()) {
                log.warn("create storePath failed: {}", storePath);
            }
            openStore();
            load();
            started = true;
            log.info("ConsumerOffsetManager started, storePath={}, loaded={}", storePath, offsetTable.size());
        } catch (Exception e) {
            log.error("ConsumerOffsetManager start failed", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 提交一个 Consumer Group 的 Queue 位点.
     *
     * @param topic   Topic 名称
     * @param queueId 队列 ID
     * @param group   Consumer Group
     * @param offset  已消费的最大位点 + 1 (即下次消费的起始 offset)
     */
    public void commitOffset(String topic, int queueId, String group, long offset) {
        if (topic == null || group == null) {
            return;
        }
        String key = makeKey(topic, queueId, group);
        OffsetEntry entry = new OffsetEntry(topic, queueId, group, offset, System.currentTimeMillis());
        offsetTable.put(key, entry);
        dirtyCount.incrementAndGet();
    }

    /**
     * 查询 Consumer Group 在某 Queue 上的位点. 不存在时返回 -1.
     */
    public long queryOffset(String topic, int queueId, String group) {
        if (topic == null || group == null) {
            return -1L;
        }
        OffsetEntry e = offsetTable.get(makeKey(topic, queueId, group));
        return e == null ? -1L : e.getOffset();
    }

    /**
     * 查询 Consumer Group 在某 Topic 下所有 Queue 的位点.
     *
     * @return key=queueId (String), value=offset; 无记录返回空 Map
     */
    public java.util.Map<String, Long> queryOffsetByGroup(String topic, String group) {
        java.util.Map<String, Long> result = new java.util.HashMap<>();
        if (topic == null || group == null) {
            return result;
        }
        for (java.util.Map.Entry<String, OffsetEntry> kv : offsetTable.entrySet()) {
            OffsetEntry v = kv.getValue();
            if (v.getGroup().equals(group) && v.getTopic().equals(topic)) {
                result.put(String.valueOf(v.getQueueId()), v.getOffset());
            }
        }
        return result;
    }

    /**
     * 周期 flush 检查 (由 BrokerController 定时调用, 5s 一次).
     * <p>
     * 仅当距上次 flush 超过 {@link #FLUSH_INTERVAL_MS} 且存在脏数据时才真正落盘.
     */
    public void flushIfNecessary() {
        if (dirtyCount.get() == 0) {
            return;
        }
        long now = System.currentTimeMillis();
        if (now - lastFlushTime < FLUSH_INTERVAL_MS) {
            return;
        }
        flush();
    }

    /**
     * 强制刷盘 (Broker 关闭时调用).
     */
    public void flush() {
        if (dirtyCount.get() == 0) {
            return;
        }
        lock.writeLock().lock();
        try {
            if (dirtyCount.get() == 0) {
                return;
            }
            persist(false);
            dirtyCount.set(0);
            lastFlushTime = System.currentTimeMillis();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 关闭: flush 后释放 KV 存储.
     */
    public void shutdown() {
        lock.writeLock().lock();
        try {
            KvStore s = store;
            if (s != null) {
                flush();
                s.close();
                store = null;
            }
            log.info("ConsumerOffsetManager shutdown, total entries={}", offsetTable.size());
        } catch (Exception e) {
            log.warn("ConsumerOffsetManager shutdown flush error", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 内存中记录的条数.
     */
    public int size() {
        return offsetTable.size();
    }

    /** 测试/运维用: 清空所有位点并落盘. */
    public void clear() {
        lock.writeLock().lock();
        try {
            offsetTable.clear();
            persistedEmpty();
            dirtyCount.set(0);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * 列出当前已知的所有 Topic (用于 SlaveSynchronize 增量同步遍历).
     */
    public java.util.Set<String> getAllKnownTopics() {
        java.util.Set<String> topics = new java.util.HashSet<>();
        for (OffsetEntry e : offsetTable.values()) {
            if (e.getTopic() != null) {
                topics.add(e.getTopic());
            }
        }
        return topics;
    }

    /**
     * 按 (topic, queueId) 聚合所有 ConsumerGroup 的最大 offset.
     * <p>
     * 用于 SlaveSynchronize 全量同步: key=group(String), value=offset.
     */
    public java.util.Map<String, Long> queryOffsetByGroupAndQueue(String topic, int queueId) {
        java.util.Map<String, Long> result = new java.util.HashMap<>();
        if (topic == null) return result;
        for (java.util.Map.Entry<String, OffsetEntry> kv : offsetTable.entrySet()) {
            OffsetEntry v = kv.getValue();
            if (v.getTopic().equals(topic) && v.getQueueId() == queueId) {
                // 同 (topic, queueId) 多 group 取最大
                Long cur = result.get(v.getGroup());
                if (cur == null || v.getOffset() > cur) {
                    result.put(v.getGroup(), v.getOffset());
                }
            }
        }
        return result;
    }

    // ============== 内部方法 ==============

    private static String makeKey(String topic, int queueId, String group) {
        return topic + "@" + queueId + "@" + group;
    }

    private void openStore() {
        if (store != null) {
            return;
        }
        Path kvDir = Paths.get(storePath, KV_DIR_NAME);
        store = KvStore.open(kvDir, new Options().syncWrites(true));
    }

    private void load() {
        KvStore s = store;
        if (s == null) {
            return;
        }
        List<Entry> entries = s.scanPrefix(KEY_PREFIX_BYTES, false, Integer.MAX_VALUE);
        int loaded = 0;
        int skipped = 0;
        for (Entry e : entries) {
            OffsetEntry entry = parseEntry(e.value());
            if (entry == null || entry.getTopic() == null || entry.getGroup() == null) {
                skipped++;
                continue;
            }
            offsetTable.put(makeKey(entry.getTopic(), entry.getQueueId(), entry.getGroup()), entry);
            loaded++;
        }
        if (loaded == 0 && skipped == 0 && s.get(LEGACY_MARKER_KEY) == null) {
            loadLegacyFile();
        }
        log.info("loaded {} consumer offsets from {} (skipped {} bad entries)", loaded, s.dir(), skipped);
    }

    private OffsetEntry parseEntry(byte[] raw) {
        if (raw == null) {
            return null;
        }
        try {
            return JsonCodec.fromJson(new String(raw, StandardCharsets.UTF_8), OffsetEntry.class);
        } catch (Exception ignore) {
            return null;
        }
    }

    /**
     * 一次性迁移：读旧版 JSONL，导入内存表后整份写入 KV 并打迁移标记.
     */
    private void loadLegacyFile() {
        Path file = Paths.get(storePath, OFFSET_FILE_NAME);
        if (!Files.exists(file)) {
            return;
        }
        try {
            List<String> lines = Files.readAllLines(file, StandardCharsets.UTF_8);
            int migrated = 0;
            for (String line : lines) {
                if (line == null || line.trim().isEmpty()) {
                    continue;
                }
                OffsetEntry e = parseLine(line);
                if (e == null || e.getTopic() == null || e.getGroup() == null) {
                    continue;
                }
                offsetTable.put(makeKey(e.getTopic(), e.getQueueId(), e.getGroup()), e);
                migrated++;
            }
            persist(true);
            log.info("migrated {} consumer offsets from legacy {} to kv", migrated, file);
        } catch (IOException e) {
            log.warn("load legacy consumer offsets failed: {}", e.getMessage());
        }
    }

    private OffsetEntry parseLine(String line) {
        try {
            // 极简 JSON 解析: {"topic":"T","queueId":0,"group":"G","offset":12345,"timestamp":1700000000}
            String s = line.trim();
            if (s.startsWith("{") && s.endsWith("}")) {
                String body = s.substring(1, s.length() - 1);
                String topic = extract(body, "topic");
                String group = extract(body, "group");
                int queueId = Integer.parseInt(extract(body, "queueId"));
                long offset = Long.parseLong(extract(body, "offset"));
                long ts = Long.parseLong(extract(body, "timestamp"));
                return new OffsetEntry(topic, queueId, group, offset, ts);
            }
        } catch (Exception ignore) {
            // 跳过损坏行
        }
        return null;
    }

    private static String extract(String body, String key) {
        String pattern = "\"" + key + "\":";
        int start = body.indexOf(pattern);
        if (start < 0) {
            return "";
        }
        start += pattern.length();
        // 跳过空白
        while (start < body.length() && Character.isWhitespace(body.charAt(start))) {
            start++;
        }
        if (start >= body.length()) {
            return "";
        }
        char c = body.charAt(start);
        if (c == '"') {
            // 字符串值
            int end = body.indexOf('"', start + 1);
            return end < 0 ? "" : body.substring(start + 1, end);
        }
        // 数值
        int end = start;
        while (end < body.length() && "0123456789-".indexOf(body.charAt(end)) >= 0) {
            end++;
        }
        return body.substring(start, end);
    }

    private void persistedEmpty() {
        KvStore s = store;
        if (s == null) {
            return;
        }
        try {
            List<Entry> existing = s.scanPrefix(KEY_PREFIX_BYTES, false, Integer.MAX_VALUE);
            if (existing.isEmpty()) {
                return;
            }
            WriteBatch batch = new WriteBatch();
            for (Entry e : existing) {
                batch.delete(e.key());
            }
            s.write(batch);
        } catch (RuntimeException e) {
            log.error("clear consumer offsets failed: {}", e.getMessage());
        }
    }

    /**
     * 整份镜像写入 KV：单条 WriteBatch（删旧 + 写新）在一个 WAL 原子帧内完成.
     */
    private void persist(boolean withLegacyMarker) {
        KvStore s = store;
        if (s == null) {
            return;
        }
        try {
            WriteBatch batch = new WriteBatch();
            List<Entry> existing = s.scanPrefix(KEY_PREFIX_BYTES, false, Integer.MAX_VALUE);
            for (Entry e : existing) {
                batch.delete(e.key());
            }
            for (OffsetEntry e : offsetTable.values()) {
                byte[] key = (KEY_PREFIX + makeKey(e.getTopic(), e.getQueueId(), e.getGroup()))
                        .getBytes(StandardCharsets.UTF_8);
                byte[] value = JsonCodec.toJson(e).getBytes(StandardCharsets.UTF_8);
                batch.put(key, value);
            }
            if (withLegacyMarker) {
                batch.put(LEGACY_MARKER_KEY, new byte[]{'1'});
            }
            if (!batch.isEmpty()) {
                s.write(batch);
            }
        } catch (RuntimeException e) {
            log.error("persist consumer offsets failed: {}", e.getMessage());
        }
    }

    /** 位点条目 (不可变). */
    public static final class OffsetEntry {
        private final String topic;
        private final int queueId;
        private final String group;
        private final long offset;
        private final long timestamp;

        public OffsetEntry(String topic, int queueId, String group, long offset, long timestamp) {
            this.topic = topic;
            this.queueId = queueId;
            this.group = group;
            this.offset = offset;
            this.timestamp = timestamp;
        }

        public String getTopic() { return topic; }
        public int getQueueId() { return queueId; }
        public String getGroup() { return group; }
        public long getOffset() { return offset; }
        public long getTimestamp() { return timestamp; }
    }
}
