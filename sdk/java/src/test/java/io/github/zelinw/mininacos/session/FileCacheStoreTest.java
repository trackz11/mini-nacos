package io.github.zelinw.mininacos.session;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** FileCacheStore 测试：落盘出现、load roundtrip、损坏容忍、防抖 + close 强制落盘。 */
class FileCacheStoreTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    private static Snapshot sampleSnapshot() {
        return new Snapshot(Instant.now(),
                List.of(new CachedConfig("ns", "g", "d", "dg-1", "content-1")),
                List.of(new CachedService("ns", "svc",
                        List.of(new Instance("10.0.0.1", 8080, 1.5, true,
                                Map.of("zone", "a"), Instant.EPOCH)))));
    }

    /** save 后文件出现（首次 save 立即落盘）；load roundtrip 各字段一致；无文件时 empty。 */
    @Test
    void savePersistsAndLoadRoundTrips(@TempDir Path dir) {
        FileCacheStore store = new FileCacheStore(dir);
        try {
            assertTrue(store.load().isEmpty()); // 无文件 → empty

            Snapshot snap = sampleSnapshot();
            store.save(snap);
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                    assertTrue(Files.exists(dir.resolve(FileCacheStore.SNAPSHOT_FILE))));

            Snapshot loaded = store.load().orElseThrow();
            assertEquals(snap.savedAt, loaded.savedAt);

            assertEquals(1, loaded.configs.size());
            CachedConfig c = loaded.configs.get(0);
            assertEquals("ns", c.namespace);
            assertEquals("g", c.group);
            assertEquals("d", c.dataId);
            assertEquals("dg-1", c.digest);
            assertEquals("content-1", c.content);

            assertEquals(1, loaded.services.size());
            CachedService s = loaded.services.get(0);
            assertEquals("ns", s.namespace);
            assertEquals("svc", s.serviceName);
            assertEquals(1, s.instances.size());
            Instance i = s.instances.get(0);
            assertEquals("10.0.0.1", i.ip);
            assertEquals(8080, i.port);
            assertEquals(1.5, i.weight);
            assertTrue(i.healthy);
            assertEquals(Map.of("zone", "a"), i.metadata);
            assertEquals(Instant.EPOCH, i.registeredAt);
        } finally {
            store.close();
        }
    }

    /** 写损坏 JSON → load 返回 empty（仅记日志，不抛、不阻断启动）。 */
    @Test
    void loadReturnsEmptyOnCorruptedFile(@TempDir Path dir) throws Exception {
        Files.writeString(dir.resolve(FileCacheStore.SNAPSHOT_FILE),
                "{not-json", StandardCharsets.UTF_8);

        FileCacheStore store = new FileCacheStore(dir);
        try {
            assertTrue(store.load().isEmpty());
        } finally {
            store.close();
        }
    }

    /** 防抖窗口内的第二次 save 不落盘；save 后立刻 close → 立即落盘（不等防抖），且幂等。 */
    @Test
    void closeFlushesPendingSaveImmediately(@TempDir Path dir) {
        FileCacheStore store = new FileCacheStore(dir);
        try {
            store.save(new Snapshot(Instant.now(),
                    List.of(new CachedConfig("ns", "g", "a", "dg", "1")), List.of()));
            // 首次 save：无近期落盘记录，立即落盘
            assertEquals("a", store.load().orElseThrow().configs.get(0).dataId);

            store.save(new Snapshot(Instant.now(),
                    List.of(new CachedConfig("ns", "g", "b", "dg", "2")), List.of())); // 窗口内 → 定时落盘
            assertEquals("a", store.load().orElseThrow().configs.get(0).dataId); // 尚未写

            store.close(); // 强制 flush，立即生效
            assertEquals("b", store.load().orElseThrow().configs.get(0).dataId);
            assertDoesNotThrow(store::close); // 幂等
        } finally {
            store.close();
        }
    }
}
