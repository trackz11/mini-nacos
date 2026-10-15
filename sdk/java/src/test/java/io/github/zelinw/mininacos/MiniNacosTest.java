package io.github.zelinw.mininacos;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.testinfra.FakeRestServer;
import io.github.zelinw.mininacos.testinfra.FakeWsServer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/**
 * 高级门面端到端测试（design-m9 §12）：真协议全链路——init → REST 拉初值 →
 * WS 订阅 → FakeWsServer 组播 config.push → holder 原子替换。
 * fake 服务 bind 127.0.0.1:0，退避 50~200ms 加速；@AfterEach 统一清理。
 */
@Timeout(30)
class MiniNacosTest {

    /** 各测试登记的 fake 服务端，@AfterEach 统一关闭。 */
    private final List<AutoCloseable> fakes = new CopyOnWriteArrayList<>();

    /** 测试用配置：指向 fake 前门 + 加速退避。 */
    private static ClientConfig config(String addr) {
        return ClientConfig.builder()
                .serverAddr(addr)
                .backoff(Duration.ofMillis(50), Duration.ofMillis(200))
                .build();
    }

    /** 起 REST + WS 前门并 init 门面；返回两个 fake 供测试操作路由与推送。 */
    private Fakes startFakes() {
        FakeRestServer rest = new FakeRestServer();
        FakeWsServer ws = new FakeWsServer(rest);
        fakes.add(rest);
        fakes.add(ws);
        rest.start();
        ws.start();
        return new Fakes(rest, ws);
    }

    private record Fakes(FakeRestServer rest, FakeWsServer ws) {
    }

    /** init 门面并等 WS 连接建立。 */
    private static void initFacade(Fakes fakes) {
        MiniNacos.init(config(fakes.ws().addr()));
        fakes.ws().awaitConnections(1);
    }

    /** 预置 GET /v1/cs/config 路由（路由键不含查询串），content 为内层原始文本。 */
    private static void routeConfig(FakeRestServer rest, String dataId, String content) {
        ObjectNode cfg = Json.MAPPER.createObjectNode();
        cfg.put("namespace", "public")
                .put("group", "DEFAULT_GROUP")
                .put("dataId", dataId)
                .put("content", content)
                .put("digest", "v0")
                .put("format", "json");
        rest.route("GET", "/v1/cs/config", cfg);
    }

    /** 测试用配置载体：公共字段 + 缺省构造，Jackson 直接解码。 */
    public static final class AppConfig {
        public String name;
        public int replicas;

        public AppConfig() {
        }
    }

    @AfterEach
    void tearDown() {
        MiniNacos.close();
        for (AutoCloseable fake : fakes) {
            try {
                fake.close();
            } catch (Exception ignored) {
                // 清理尽力而为
            }
        }
        fakes.clear();
    }

    @Test
    void loadInitialValueThenPushUpdatesHolder() {
        Fakes fakes = startFakes();
        routeConfig(fakes.rest(), "app.json", "{\"name\":\"a\",\"replicas\":2}");
        initFacade(fakes);

        ConfigHolder<AppConfig> holder = MiniNacos.loadAndListen("app.json", AppConfig.class);
        // 先拉初值：loadAndListen 返回即有值（REST 同步完成）
        assertThat(holder.get()).isNotNull();
        assertThat(holder.get().name).isEqualTo("a");
        assertThat(holder.get().replicas).isEqualTo(2);

        // 推送新内容 → holder 原子替换
        fakes.ws().pushConfig("public", "DEFAULT_GROUP", "app.json", "v1",
                "{\"name\":\"b\",\"replicas\":9}");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> holder.get() != null && holder.get().replicas == 9);
        assertThat(holder.get().name).isEqualTo("b");
    }

    @Test
    void badJsonPushKeepsLastGoodValue() {
        Fakes fakes = startFakes();
        routeConfig(fakes.rest(), "app.json", "{\"name\":\"a\",\"replicas\":2}");
        initFacade(fakes);
        ConfigHolder<AppConfig> holder = MiniNacos.loadAndListen("app.json", AppConfig.class);
        assertThat(holder.get().replicas).isEqualTo(2);

        // 推送坏 JSON：warn 保留旧值（坏配置不清空线上配置）
        fakes.ws().pushConfig("public", "DEFAULT_GROUP", "app.json", "v1", "{not-json");
        // 等 ack 确认推送已被会话消费，再断言旧值稳定
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> !fakes.ws().framesOfType("ack").isEmpty());
        assertThat(holder.get().name).isEqualTo("a");
        assertThat(holder.get().replicas).isEqualTo(2);
    }

    @Test
    void customDecoderOverload() {
        Fakes fakes = startFakes();
        routeConfig(fakes.rest(), "app.txt", "replicas: 3");
        initFacade(fakes);

        ConfigHolder<Integer> holder = MiniNacos.loadAndListen("app.txt",
                s -> Integer.parseInt(s.replace("replicas:", "").trim()));
        assertThat(holder.get()).isEqualTo(3);

        fakes.ws().pushConfig("public", "DEFAULT_GROUP", "app.txt", "v1", "replicas: 9");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> holder.get() != null && holder.get() == 9);
    }

    @Test
    void onChangeVariantReceivesCallbackAndIsolatesFailures() {
        Fakes fakes = startFakes();
        routeConfig(fakes.rest(), "app.json", "{\"name\":\"a\",\"replicas\":1}");
        initFacade(fakes);

        AtomicInteger calls = new AtomicInteger();
        ConfigHolder<AppConfig> holder = MiniNacos.loadAndListen("app.json", AppConfig.class, cfg -> {
            calls.incrementAndGet();
            throw new RuntimeException("boom"); // 回调异常只 warn，不得影响 holder 更新
        });
        assertThat(holder.get().replicas).isEqualTo(1);
        assertThat(calls.get()).isEqualTo(0); // 初值是"置"不是"替换"，不触发 onChange（design-m9 §12.3）

        fakes.ws().pushConfig("public", "DEFAULT_GROUP", "app.json", "v1",
                "{\"name\":\"b\",\"replicas\":5}");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> holder.get() != null && holder.get().replicas == 5);
        assertThat(calls.get()).isEqualTo(1);
        assertThat(holder.get().name).isEqualTo("b");
    }

    @Test
    void initCloseLifecycle() {
        Fakes fakes = startFakes();
        assertThat(MiniNacos.client()).isNull();

        initFacade(fakes);
        MiniNacosClient first = MiniNacos.client();
        assertThat(first).isNotNull();

        // 重复 init 抛 IllegalStateException，单例不变
        assertThatThrownBy(() -> MiniNacos.init(config(fakes.ws().addr())))
                .isInstanceOf(IllegalStateException.class);
        assertThat(MiniNacos.client()).isSameAs(first);

        // close 幂等，摘除单例
        MiniNacos.close();
        assertThat(MiniNacos.client()).isNull();
        assertThatCode(MiniNacos::close).doesNotThrowAnyException();

        // close 后可再次 init（复用同一 fake 前门，得到新实例）
        initFacade(fakes);
        assertThat(MiniNacos.client()).isNotNull().isNotSameAs(first);
    }

    @Test
    void loadFailureFallsBackToPush() {
        Fakes fakes = startFakes(); // 不注册路由 → GET /v1/cs/config 404（未发布）
        initFacade(fakes);

        // load 失败不抛，holder 初值为 null
        ConfigHolder<AppConfig> holder = assertDoesNotThrow(
                () -> MiniNacos.loadAndListen("app.json", AppConfig.class));
        assertThat(holder.get()).isNull();

        // 后续推送到达 → holder 仍能拿到推送值（load 失败靠推送兜底）
        fakes.ws().pushConfig("public", "DEFAULT_GROUP", "app.json", "v1",
                "{\"name\":\"c\",\"replicas\":7}");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> holder.get() != null && holder.get().replicas == 7);
        assertThat(holder.get().name).isEqualTo("c");
    }
}
