package io.github.zelinw.mininacos;

import io.github.zelinw.mininacos.api.Config;
import io.github.zelinw.mininacos.api.Picker;
import io.github.zelinw.mininacos.api.RegisterOptions;
import io.github.zelinw.mininacos.session.ContentEvent;
import io.github.zelinw.mininacos.session.Instance;
import io.github.zelinw.mininacos.testinfra.FakeRestServer;
import io.github.zelinw.mininacos.testinfra.FakeWsServer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;

/**
 * 门面端到端测试（fake 服务端见 testinfra）：客户端只感知一个地址
 * （FakeWsServer 前门，REST 经其桥接到 FakeRestServer），装配链
 * create → dial → REST/WS 全链路真实走通。退避 100~400ms 加速失败重试。
 */
@Timeout(30)
class MiniNacosClientTest {

    /** 测试用配置：指向 fake 前门 + 加速退避。 */
    private static ClientConfig config(String addr) {
        return ClientConfig.builder()
                .serverAddr(addr)
                .backoff(Duration.ofMillis(100), Duration.ofMillis(400))
                .build();
    }

    /** 起 REST 路由 + WS 前门并监听；返回前门（客户端唯一地址）。 */
    private static FakeWsServer startFakes(FakeRestServer rest, FakeWsServer ws) {
        rest.start();
        ws.start();
        return ws;
    }

    @Test
    void configGetAndListenPush() {
        try (FakeRestServer rest = new FakeRestServer();
             FakeWsServer ws = new FakeWsServer(rest)) {
            rest.route("GET", "/v1/cs/config", """
                    {"namespace":"public","group":"DEFAULT_GROUP","dataId":"app.json",\
                    "content":"a=1","digest":"v0","format":"json"}""");
            startFakes(rest, ws);
            try (MiniNacosClient client = MiniNacosClient.create(config(ws.addr()))) {
                ws.awaitConnections(1);

                // get 走 REST fake 解码
                Config c = client.config().get("app.json");
                assertThat(c.content).isEqualTo("a=1");
                assertThat(c.digest).isEqualTo("v0");
                assertThat(c.namespace).isEqualTo("public");
                assertThat(c.group).isEqualTo("DEFAULT_GROUP");
                assertThat(rest.requests("GET", "/v1/cs/config")).isNotEmpty();

                // listen 后注入 config.push（digest=v1）→ 回调收到 content
                List<ContentEvent> events = new CopyOnWriteArrayList<>();
                client.config().listen("app.json", events::add);
                ws.pushConfig("public", "DEFAULT_GROUP", "app.json", "v1", "a=2");
                Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> !events.isEmpty());
                assertThat(events.get(0).content).isEqualTo("a=2");
                assertThat(events.get(0).digest).isEqualTo("v1");
                assertThat(events.get(0).fromCache).isFalse();

                // 同 digest 再推 → 不再回调；先等两条 ack 确认推送均已被会话消费，再断言稳定
                ws.pushConfig("public", "DEFAULT_GROUP", "app.json", "v1", "a=2");
                Awaitility.await().atMost(Duration.ofSeconds(5))
                        .until(() -> ws.framesOfType("ack").size() >= 2);
                assertThat(events).hasSize(1);
            }
        }
    }

    @Test
    void namingRegisterAndSubscribe() {
        try (FakeRestServer rest = new FakeRestServer();
             FakeWsServer ws = new FakeWsServer(rest)) {
            rest.route("POST", "/v1/ns/instance", "{\"ok\":true}");
            rest.route("PUT", "/v1/ns/beat", "{\"ok\":true}");
            rest.route("DELETE", "/v1/ns/instance", "{\"ok\":true}");
            startFakes(rest, ws);
            try (MiniNacosClient client = MiniNacosClient.create(config(ws.addr()))) {
                ws.awaitConnections(1);

                // register 走 POST /v1/ns/instance（body 携带服务与实例信息）
                client.naming().register("demo", "10.0.0.1", 8080,
                        RegisterOptions.builder().weight(2).metadata(Map.of("v", "1")).build());
                Awaitility.await().atMost(Duration.ofSeconds(5))
                        .until(() -> !rest.requests("POST", "/v1/ns/instance").isEmpty());
                assertThat(rest.requests("POST", "/v1/ns/instance").get(0).body())
                        .contains("demo").contains("10.0.0.1");

                // subscribe 后注入 service.push → Picker 可用
                List<List<Instance>> changes = new CopyOnWriteArrayList<>();
                Picker picker = client.naming().subscribe("demo", changes::add);
                ws.pushService("public", "demo", List.of(new Instance(
                        "10.0.0.1", 8080, 2.0, true, Map.of("v", "1"), Instant.parse("2026-01-01T00:00:00Z"))));
                // 契约「先整体替换 Picker 再触发 onChanged」：等 onChanged 到达，pick 必已可用
                Awaitility.await().atMost(Duration.ofSeconds(5))
                        .until(() -> !changes.isEmpty());
                assertThat(picker.pick()).hasValueSatisfying(i -> {
                    assertThat(i.ip).isEqualTo("10.0.0.1");
                    assertThat(i.port).isEqualTo(8080);
                });
            }
        }
    }

    @Test
    void closeDeregistersAllAndIsIdempotent() {
        try (FakeRestServer rest = new FakeRestServer();
             FakeWsServer ws = new FakeWsServer(rest)) {
            rest.route("POST", "/v1/ns/instance", "{\"ok\":true}");
            rest.route("PUT", "/v1/ns/beat", "{\"ok\":true}");
            rest.route("DELETE", "/v1/ns/instance", "{\"ok\":true}");
            startFakes(rest, ws);
            MiniNacosClient client = MiniNacosClient.create(config(ws.addr()));
            ws.awaitConnections(1);
            client.naming().register("demo", "10.0.0.1", 8080);
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> !rest.requests("POST", "/v1/ns/instance").isEmpty());

            client.close();
            // close 注销：fake REST 收到 DELETE /v1/ns/instance
            Awaitility.await().atMost(Duration.ofSeconds(5))
                    .until(() -> !rest.requests("DELETE", "/v1/ns/instance").isEmpty());

            // 幂等：再次 close 不抛
            assertThatCode(client::close).doesNotThrowAnyException();
        }
    }

    @Test
    void degradedStartWithFailoverCache(@TempDir Path dir) {
        // serverAddr 指向无监听端口：dial 必败；开启容灾 → 降级启动不抛
        ClientConfig cfg = ClientConfig.builder()
                .serverAddr("127.0.0.1:1")
                .backoff(Duration.ofMillis(100), Duration.ofMillis(400))
                .failoverCacheDir(dir)
                .build();
        MiniNacosClient client = assertDoesNotThrow(() -> MiniNacosClient.create(cfg));
        assertThatCode(client::close).doesNotThrowAnyException();
    }
}
