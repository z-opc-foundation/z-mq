package com.zifang.z.mq.nameserver.kvconfig;

import com.zifang.util.json.JsonUtil;
import com.zifang.util.json.define.TypeReference;
import com.zifang.util.kv.Entry;
import com.zifang.util.kv.KvStore;
import com.zifang.util.kv.Options;
import com.zifang.util.kv.WriteBatch;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * KV配置管理器
 * 管理NameServer的键值对配置，支持命名空间的配置存储
 * <p>
 * 持久化落在与 {@code configPath} 同目录的 {@value #KV_DIR_NAME}（z-util-kv）下，
 * 每个命名空间一条 KV 记录；旧版 {@code kvConfig.json} 首次加载时自动迁移并打迁移标记。
 */
public class KVConfigManager {

    private static final Logger log = LogManager.getLogger(KVConfigManager.class);

    /** KV 存储子目录名（相对 configPath 所在目录）. */
    public static final String KV_DIR_NAME = "kv_config_kv";

    private static final String KEY_PREFIX = "ns/";
    private static final byte[] KEY_PREFIX_BYTES = KEY_PREFIX.getBytes(StandardCharsets.UTF_8);
    private static final byte[] LEGACY_MARKER_KEY = "meta/legacy_imported".getBytes(StandardCharsets.UTF_8);

    // 配置文件路径（旧版 JSON 文件，仅用于一次性迁移导入）
    private final String configPath;

    // 配置表：namespace -> (key -> value)
    private final Map<String, Map<String, String>> configTable = new HashMap<>();

    public KVConfigManager(String configPath) {
        this.configPath = configPath;
    }

    /**
     * KV 存储目录（由 configPath 所在目录推导）.
     */
    public Path getKvDir() {
        Path file = Paths.get(configPath);
        Path parent = file.getParent();
        if (parent == null) {
            parent = Paths.get(".");
        }
        return parent.resolve(KV_DIR_NAME);
    }

    /**
     * 加载配置
     */
    public synchronized void load() {
        if (configPath == null || configPath.isEmpty()) {
            log.info("KV config path is empty, skip load");
            return;
        }
        File file = new File(configPath);
        KvStore store = null;
        try {
            store = KvStore.open(getKvDir(), new Options().syncWrites(true));
            List<Entry> entries = store.scanPrefix(KEY_PREFIX_BYTES, false, Integer.MAX_VALUE);
            int loaded = 0;
            int skipped = 0;
            for (Entry e : entries) {
                String json = new String(e.value(), StandardCharsets.UTF_8);
                Map<String, String> nsMap = parseNamespace(json);
                if (nsMap == null) {
                    skipped++;
                    continue;
                }
                String ns = new String(e.key(), StandardCharsets.UTF_8).substring(KEY_PREFIX.length());
                configTable.put(ns, new HashMap<>(nsMap));
                loaded++;
            }
            if (loaded == 0 && skipped == 0 && store.get(LEGACY_MARKER_KEY) == null && file.exists()) {
                loadLegacyFile(store, file);
            }
            log.info("KV config loaded successfully from {}, namespaces={}", getKvDir(), configTable.size());
        } catch (Exception e) {
            // 语义要求不变：load() 遇到坏内容不往外抛。
            log.error("Failed to load KV config from {}", configPath, e);
        } finally {
            closeQuietly(store);
        }
    }

    /**
     * 持久化配置
     */
    public synchronized void persist() {
        if (configPath == null || configPath.isEmpty()) {
            return;
        }
        KvStore store = null;
        try {
            store = KvStore.open(getKvDir(), new Options().syncWrites(true));
            WriteBatch batch = new WriteBatch();
            for (Entry e : store.scanPrefix(KEY_PREFIX_BYTES, false, Integer.MAX_VALUE)) {
                batch.delete(e.key());
            }
            for (Map.Entry<String, Map<String, String>> entry : configTable.entrySet()) {
                byte[] key = (KEY_PREFIX + entry.getKey()).getBytes(StandardCharsets.UTF_8);
                byte[] value = JsonUtil.toJsonExcludingNulls(entry.getValue()).getBytes(StandardCharsets.UTF_8);
                batch.put(key, value);
            }
            batch.put(LEGACY_MARKER_KEY, new byte[]{'1'});
            if (!batch.isEmpty()) {
                store.write(batch);
            }
            store.flush();
            log.info("KV config persisted successfully to {}", getKvDir());
        } catch (Exception e) {
            log.error("Failed to persist KV config to {}", configPath, e);
        } finally {
            closeQuietly(store);
        }
    }

    /**
     * 一次性迁移：读旧版 JSON 文件，导入内存表后整份写入 KV 并打迁移标记.
     */
    private void loadLegacyFile(KvStore store, File file) {
        try {
            String json = new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
            Map<String, Map<String, String>> loaded = JsonUtil.fromJson(json,
                    new TypeReference<Map<String, Map<String, String>>>() {
                    });
            if (loaded != null) {
                for (Map.Entry<String, Map<String, String>> entry : loaded.entrySet()) {
                    if (entry.getKey() != null && entry.getValue() != null) {
                        configTable.put(entry.getKey(), new HashMap<>(entry.getValue()));
                    }
                }
            }
            WriteBatch batch = new WriteBatch();
            for (Entry e : store.scanPrefix(KEY_PREFIX_BYTES, false, Integer.MAX_VALUE)) {
                batch.delete(e.key());
            }
            for (Map.Entry<String, Map<String, String>> entry : configTable.entrySet()) {
                batch.put((KEY_PREFIX + entry.getKey()).getBytes(StandardCharsets.UTF_8),
                        JsonUtil.toJsonExcludingNulls(entry.getValue()).getBytes(StandardCharsets.UTF_8));
            }
            batch.put(LEGACY_MARKER_KEY, new byte[]{'1'});
            store.write(batch);
            store.flush();
            log.info("migrated {} namespaces from legacy {} to kv", configTable.size(), file);
        } catch (Exception e) {
            // 旧文件坏内容不迁移, 也不往外抛。
            log.error("Failed to load KV config from {}", configPath, e);
        }
    }

    private static Map<String, String> parseNamespace(String json) {
        try {
            return JsonUtil.fromJson(json, new TypeReference<Map<String, String>>() {
            });
        } catch (Exception ignore) {
            return null;
        }
    }

    private static void closeQuietly(KvStore store) {
        if (store == null) {
            return;
        }
        try {
            store.close();
        } catch (Exception e) {
            log.debug("关闭 KV store 失败: {}", e.toString());
        }
    }

    /**
     * 添加/更新配置
     */
    public synchronized void putConfig(String namespace, String key, String value) {
        configTable.computeIfAbsent(namespace, k -> new HashMap<>()).put(key, value);
    }

    /**
     * 获取配置
     */
    public synchronized String getConfig(String namespace, String key) {
        Map<String, String> namespaceConfig = configTable.get(namespace);
        return namespaceConfig != null ? namespaceConfig.get(key) : null;
    }

    /**
     * 删除配置
     */
    public synchronized void deleteConfig(String namespace, String key) {
        Map<String, String> namespaceConfig = configTable.get(namespace);
        if (namespaceConfig != null) {
            namespaceConfig.remove(key);
            if (namespaceConfig.isEmpty()) {
                configTable.remove(namespace);
            }
        }
    }

    /**
     * 获取命名空间下的所有配置
     */
    public synchronized Map<String, String> getConfigsByNamespace(String namespace) {
        Map<String, String> namespaceConfig = configTable.get(namespace);
        return namespaceConfig != null ? new HashMap<>(namespaceConfig) : new HashMap<>();
    }

    /**
     * 获取所有配置表（副本）
     */
    public synchronized Map<String, Map<String, String>> getAllConfigs() {
        Map<String, Map<String, String>> result = new HashMap<>();
        for (Map.Entry<String, Map<String, String>> entry : configTable.entrySet()) {
            result.put(entry.getKey(), new HashMap<>(entry.getValue()));
        }
        return result;
    }

    /**
     * 获取所有命名空间
     */
    public synchronized Set<String> getAllNamespaces() {
        return new HashSet<>(configTable.keySet());
    }

    /**
     * 清空所有配置
     */
    public synchronized void clearAll() {
        configTable.clear();
    }

    /**
     * 打印所有配置（用于日志）
     */
    public synchronized void printAllPeriodically() {
        log.info("--------------------------------------------------------");
        log.info("KV Config Table: ");
        for (Map.Entry<String, Map<String, String>> namespaceEntry : configTable.entrySet()) {
            String namespace = namespaceEntry.getKey();
            log.info("  Namespace: {}", namespace);
            for (Map.Entry<String, String> configEntry : namespaceEntry.getValue().entrySet()) {
                log.info("    {} = {}", configEntry.getKey(), configEntry.getValue());
            }
        }
        log.info("--------------------------------------------------------");
    }
}
