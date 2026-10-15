package io.github.zelinw.mininacos.session;

import io.github.zelinw.mininacos.MiniNacosException;
import io.github.zelinw.mininacos.TransportClosedException;
import io.github.zelinw.mininacos.transport.Message;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Session 会话层行为测试：订阅帧、digest 去重、ack、重放、容灾播种与降级发送。 */
class SessionTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    private FakeTransport tp;
    private Session session;

    @BeforeEach
    void setUp() {
        tp = new FakeTransport();
        session = new Session(tp);
    }

    @AfterEach
    void tearDown() {
        session.close();
    }

    /** 1) subscribeConfig 发出订阅帧：type/seq/data 字段正确，group 空串补 DEFAULT_GROUP。 */
    @Test
    void subscribeConfigSendsFrameAndFillsDefaultGroup() {
        session.subscribeConfig("ns", "", "app.properties", "d1", ev -> { });

        List<Message> frames = tp.sentFramesOfType(Session.FRAME_CONFIG_SUBSCRIBE);
        assertEquals(1, frames.size());
        Message m = frames.get(0);
        assertEquals("config.subscribe", m.type);
        assertEquals(1L, m.seq); // seq 从 1 起
        assertEquals("ns", m.data.get("namespace").asText());
        assertEquals("DEFAULT_GROUP", m.data.get("group").asText());
        assertEquals("app.properties", m.data.get("dataId").asText());
        assertEquals("d1", m.data.get("digest").asText());
    }

    /** digest 为空串时订阅帧不携带 digest 字段（照 Go omitempty）。 */
    @Test
    void subscribeFrameOmitsDigestWhenEmpty() {
        session.subscribeConfig("ns", "g", "d", "", ev -> { });

        Message m = tp.sentFramesOfType(Session.FRAME_CONFIG_SUBSCRIBE).get(0);
        assertNull(m.data.get("digest"));
    }

    /** 2) push 相同 digest → 不触发回调，仅回 ack（seq 与 data.seq 均为 push 的 seq）。 */
    @Test
    void configPushWithSameDigestSkipsCallbackAndAcks() {
        AtomicBoolean called = new AtomicBoolean(false);
        session.subscribeConfig("ns", "g", "d", "dig-1", ev -> called.set(true));
        tp.injectPush("config.push", 42,
                "{\"namespace\":\"ns\",\"group\":\"g\",\"dataId\":\"d\","
                        + "\"digest\":\"dig-1\",\"content\":\"v1\"}");

        Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                assertEquals(1, tp.sentFramesOfType(Session.FRAME_ACK).size()));
        assertFalse(called.get());
        Message ack = tp.sentFramesOfType(Session.FRAME_ACK).get(0);
        assertEquals("ack", ack.type);
        assertEquals(42L, ack.seq);
        assertEquals(42L, ack.data.get("seq").asLong());
    }

    /** 3) push 不同 digest → 收到 ContentEvent（内容正确）且回 ack。 */
    @Test
    void configPushWithNewDigestDeliversEventAndAcks() {
        AtomicReference<ContentEvent> got = new AtomicReference<>();
        session.subscribeConfig("ns", "g", "d", "old", got::set);
        tp.injectPush("config.push", 7,
                "{\"namespace\":\"ns\",\"group\":\"g\",\"dataId\":\"d\","
                        + "\"digest\":\"new\",\"content\":\"hello\"}");

        Awaitility.await().atMost(TIMEOUT).until(() -> got.get() != null);
        ContentEvent ev = got.get();
        assertEquals("ns", ev.namespace);
        assertEquals("g", ev.group);
        assertEquals("d", ev.dataId);
        assertEquals("hello", ev.content);
        assertEquals("new", ev.digest);
        assertFalse(ev.fromCache);

        Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                assertEquals(1, tp.sentFramesOfType(Session.FRAME_ACK).size()));
        assertEquals(7L, tp.sentFramesOfType(Session.FRAME_ACK).get(0).seq);
    }

    /** 4) 退订后 push 不再回调（仍回 ack，照 Go 无条件确认）。 */
    @Test
    void configPushAfterUnsubscribeDoesNotCallback() {
        AtomicBoolean called = new AtomicBoolean(false);
        session.subscribeConfig("ns", "g", "d", "old", ev -> called.set(true));
        session.unsubscribeConfig("ns", "g", "d");

        tp.injectPush("config.push", 8,
                "{\"namespace\":\"ns\",\"group\":\"g\",\"dataId\":\"d\","
                        + "\"digest\":\"new\",\"content\":\"x\"}");

        // 等 push 被分发线程消费（ack 已回）后再断言无回调
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                assertEquals(1, tp.sentFramesOfType(Session.FRAME_ACK).size()));
        assertFalse(called.get());
    }

    /** 5) fireReconnect 后全部订阅按当前 digest 重放（config 带推送后的新指纹，service 重发）。 */
    @Test
    void reconnectReplaysAllSubscriptionsWithCurrentDigest() {
        AtomicReference<ContentEvent> got = new AtomicReference<>();
        session.subscribeConfig("ns", "g", "d", "old", got::set);
        session.subscribeService("ns", "svc", list -> { });

        // 推送一次新 digest，使本地指纹更新到 "new"
        tp.injectPush("config.push", 9,
                "{\"namespace\":\"ns\",\"group\":\"g\",\"dataId\":\"d\","
                        + "\"digest\":\"new\",\"content\":\"x\"}");
        Awaitility.await().atMost(TIMEOUT).until(() -> got.get() != null);

        tp.fireReconnect();

        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> {
            List<Message> configs = tp.sentFramesOfType(Session.FRAME_CONFIG_SUBSCRIBE);
            assertEquals(2, configs.size()); // 初次 + 重放
            assertEquals("new", configs.get(1).data.get("digest").asText()); // 按当前 digest
            assertEquals(2, tp.sentFramesOfType(Session.FRAME_SERVICE_SUBSCRIBE).size());
        });
    }

    /**
     * 6) service push 整体替换 + 回调列表拷贝：回调方 clear 入参不影响内部
     * （用容灾落盘观察内部状态），第二次推送整体替换而非合并。
     */
    @Test
    void servicePushReplacesCacheAndCallbackGetsCopy(@TempDir Path dir) {
        FileCacheStore store = new FileCacheStore(dir);
        try {
            tp = new FakeTransport();
            session = new Session(tp, store); // 容灾开启：persistCache 生效
            List<Integer> sizes = new ArrayList<>();
            session.subscribeService("ns", "svc", list -> {
                sizes.add(list.size()); // 先记录回调拿到的列表大小
                list.clear();           // 再改写入参，验证不影响内部
            });

            tp.injectPush("service.push", 11, "{\"namespace\":\"ns\",\"serviceName\":\"svc\","
                    + "\"instances\":[{\"ip\":\"10.0.0.1\",\"port\":8080,\"weight\":1.0,\"healthy\":true},"
                    + "{\"ip\":\"10.0.0.2\",\"port\":8081,\"weight\":2.0,\"healthy\":false}]}");
            Awaitility.await().atMost(TIMEOUT).until(() -> sizes.size() == 1);
            assertEquals(2, sizes.get(0));

            // 回调 clear 的是拷贝：第一次推送的落盘快照仍是完整 2 实例
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> {
                Snapshot snap = store.load().orElseThrow();
                assertEquals(1, snap.services.size());
                assertEquals("svc", snap.services.get(0).serviceName);
                assertEquals(2, snap.services.get(0).instances.size());
            });

            // 第二次推送整体替换为 1 实例
            tp.injectPush("service.push", 12, "{\"namespace\":\"ns\",\"serviceName\":\"svc\","
                    + "\"instances\":[{\"ip\":\"10.0.0.3\",\"port\":9090,\"weight\":1.0,\"healthy\":true}]}");
            Awaitility.await().atMost(TIMEOUT).until(() -> sizes.size() == 2);
            assertEquals(1, sizes.get(1));
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> {
                Snapshot snap = store.load().orElseThrow();
                assertEquals(1, snap.services.get(0).instances.size());
                assertEquals("10.0.0.3", snap.services.get(0).instances.get(0).ip);
            });
        } finally {
            store.close();
        }
    }

    /** 7) 开容灾：预存快照 → 构造后 subscribeConfig 立即收到 FromCache 回调，订阅帧带快照 digest。 */
    @Test
    void failoverSnapshotSeedsSubscribeCallbackAndDigest(@TempDir Path dir) {
        FileCacheStore store = new FileCacheStore(dir);
        try {
            store.save(new Snapshot(Instant.now(),
                    List.of(new CachedConfig("ns", "g", "db", "snap-digest", "hello")),
                    List.of()));
            store.close(); // 强制落盘，确保磁盘上有快照

            tp = new FakeTransport();
            session = new Session(tp, store); // 构造即播种
            AtomicReference<ContentEvent> got = new AtomicReference<>();
            session.subscribeConfig("ns", "g", "db", "", got::set);

            // 播种回调在 subscribeConfig 调用线程上同步执行，返回即已触发
            ContentEvent ev = got.get();
            assertNotNull(ev);
            assertEquals("hello", ev.content);
            assertEquals("snap-digest", ev.digest);
            assertTrue(ev.fromCache);

            // 订阅帧以快照 digest 作为本地已知值
            Message sub = tp.sentFramesOfType(Session.FRAME_CONFIG_SUBSCRIBE).get(0);
            assertEquals("snap-digest", sub.data.get("digest").asText());
        } finally {
            store.close();
        }
    }

    /** 8) 容灾开启时 send 抛「未连接」→ subscribeConfig 不抛；重连后订阅被重放兜底。 */
    @Test
    void subscribeConfigSwallowsSendErrorWhenFailoverEnabled(@TempDir Path dir) {
        FileCacheStore store = new FileCacheStore(dir);
        try {
            tp.sendError = new MiniNacosException("transport not connected");
            session = new Session(tp, store);

            assertDoesNotThrow(() -> session.subscribeConfig("ns", "g", "d", "", ev -> { }));
            assertTrue(tp.sentFramesOfType(Session.FRAME_CONFIG_SUBSCRIBE).isEmpty()); // 帧未发出

            // 恢复连接并触发重连：订阅表里的条目被重放兜底
            tp.sendError = null;
            tp.fireReconnect();
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() ->
                    assertEquals(1, tp.sentFramesOfType(Session.FRAME_CONFIG_SUBSCRIBE).size()));
        } finally {
            store.close();
        }
    }

    /** 未开启容灾时发送失败原样抛（行为与 Go 一致）。 */
    @Test
    void subscribeConfigThrowsWhenNotConnectedWithoutFailover() {
        tp.sendError = new MiniNacosException("transport not connected");
        MiniNacosException e = assertThrows(MiniNacosException.class,
                () -> session.subscribeConfig("ns", "g", "d", "", ev -> { }));
        assertEquals("transport not connected", e.getMessage());
    }

    /** 传输已关闭时即使开启容灾也照抛 TransportClosedException。 */
    @Test
    void subscribeConfigRethrowsClosedEvenWithFailover(@TempDir Path dir) {
        FileCacheStore store = new FileCacheStore(dir);
        try {
            tp.sendError = new TransportClosedException();
            session = new Session(tp, store);
            assertThrows(TransportClosedException.class,
                    () -> session.subscribeConfig("ns", "g", "d", "", ev -> { }));
        } finally {
            store.close();
        }
    }
}
