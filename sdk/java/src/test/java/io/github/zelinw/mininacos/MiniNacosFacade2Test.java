package io.github.zelinw.mininacos;

import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.zelinw.mininacos.session.Instance;
import io.github.zelinw.mininacos.testinfra.FakeRestServer;
import io.github.zelinw.mininacos.testinfra.FakeWsServer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 傻瓜式二层门面端到端测试（design-m9 §12.5/§12.6）：内容级 get / 分组门面 / 服务目录。
 * 真协议全链路——init → REST 拉初值 → WS 订阅 → FakeWsServer 组播 config.push /
 * service.push。内容级注册表是静态的（close 不清表），各用例坐标互不相同，跨用例不串。
 */
@Timeout(30)
class MiniNacosFacade2Test {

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

    /** 预置 GET /v1/cs/config 路由（可指定 ns/group；路由键不含查询串），content 为内层原始文本。 */
    private static void routeConfig(FakeRestServer rest, String namespace, String group,
                                    String dataId, String content) {
        ObjectNode cfg = Json.MAPPER.createObjectNode();
        cfg.put("namespace", namespace)
                .put("group", group)
                .put("dataId", dataId)
                .put("content", content)
                .put("digest", "v0")
                .put("format", "json");
        rest.route("GET", "/v1/cs/config", cfg);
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

    /** get(dataId)：REST 初值同步返回；WS 推送自动更新；之后 get 全内存（REST 拉取不增长）。 */
    @Test
    void getLoadsInitialThenPushUpdatesInMemory() {
        Fakes fakes = startFakes();
        routeConfig(fakes.rest(), "public", "DEFAULT_GROUP", "get-a.yaml", "alpha");
        initFacade(fakes);

        // 首次 get：同步 HTTP 拉初值，返回即有值
        assertThat(MiniNacos.get("get-a.yaml")).isEqualTo("alpha");
        assertThat(fakes.rest().requests("GET", "/v1/cs/config")).hasSize(1);

        // WS 推送新内容 → 后续 get 自动拿到新值
        fakes.ws().pushConfig("public", "DEFAULT_GROUP", "get-a.yaml", "v1", "beta");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> "beta".equals(MiniNacos.get("get-a.yaml")));

        // 更新后 get 仍全内存：REST 拉取不再增长（design-m9 §12.5「之后 get 永远 O(1) 内存读」）
        assertThat(MiniNacos.get("get-a.yaml")).isEqualTo("beta");
        assertThat(fakes.rest().requests("GET", "/v1/cs/config")).hasSize(1);
    }

    /** get 三元组：同 dataId 不同 group 坐标独立，推送各归各坐标互不串。 */
    @Test
    void tripleCoordinatesStayIndependent() {
        Fakes fakes = startFakes(); // 不注册路由：两坐标初值拉取都 404（不抛），值靠推送兜底
        initFacade(fakes);

        // 同一 dataId、两个坐标：各建一份 holder，各发一次 REST 初值拉取（查询串坐标不同）
        assertThat(MiniNacos.get("prod", "PAY", "rate.yaml")).isNull();
        assertThat(MiniNacos.get("rate.yaml")).isNull();
        assertThat(fakes.rest().requests("GET", "/v1/cs/config"))
                .extracting(FakeRestServer.RecordedRequest::query)
                .containsExactlyInAnyOrder(
                        "namespace=prod&group=PAY&dataId=rate.yaml",
                        "namespace=public&group=DEFAULT_GROUP&dataId=rate.yaml");

        // PAY 坐标推送 → 只进 PAY 坐标，默认坐标仍为 null
        fakes.ws().pushConfig("prod", "PAY", "rate.yaml", "v1", "pay-v1");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> "pay-v1".equals(MiniNacos.get("prod", "PAY", "rate.yaml")));
        assertThat(MiniNacos.get("rate.yaml")).isNull();

        // 默认坐标推送 → 只进默认坐标，PAY 值不动
        fakes.ws().pushConfig("public", "DEFAULT_GROUP", "rate.yaml", "v1", "default-v1");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> "default-v1".equals(MiniNacos.get("rate.yaml")));
        assertThat(MiniNacos.get("prod", "PAY", "rate.yaml")).isEqualTo("pay-v1");
    }

    /** 未发布配置：get 返回 null 不抛；发布（推送兜底）后自动变有值。 */
    @Test
    void unpublishedConfigIsNullUntilPush() {
        Fakes fakes = startFakes(); // 不注册路由 → GET /v1/cs/config 404（未发布）
        initFacade(fakes);

        assertThat(MiniNacos.get("get-c.yaml")).isNull(); // 拉不到不抛，等推送/快照兜底

        fakes.ws().pushConfig("public", "DEFAULT_GROUP", "get-c.yaml", "v1", "later");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> "later".equals(MiniNacos.get("get-c.yaml")));
    }

    /** group() 分组门面：与 MiniNacos.get 同一坐标返回一致（同一注册表、同一 holder）。 */
    @Test
    void groupFacadeSharesRegistryWithMiniNacosGet() {
        Fakes fakes = startFakes();
        routeConfig(fakes.rest(), "prod", "PAY", "get-d.yaml", "shared-v1");
        initFacade(fakes);

        ConfigGroup pay = MiniNacos.group("prod", "PAY");
        ConfigHolder<String> holder = pay.holder("get-d.yaml");
        assertThat(holder.get()).isEqualTo("shared-v1");
        assertThat(pay.get("get-d.yaml")).isEqualTo("shared-v1");

        // 同一坐标经 MiniNacos.get 读取：拿到的是同一 holder 的同一值
        assertThat(MiniNacos.get("prod", "PAY", "get-d.yaml")).isEqualTo("shared-v1");

        // 推送后三种读法同步更新（仍是同一 holder 的整体替换）
        fakes.ws().pushConfig("prod", "PAY", "get-d.yaml", "v1", "shared-v2");
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> "shared-v2".equals(MiniNacos.get("prod", "PAY", "get-d.yaml")));
        assertThat(pay.get("get-d.yaml")).isEqualTo("shared-v2");
        assertThat(holder.get()).isEqualTo("shared-v2");
    }

    /** services：REST 注册实例 + WS service.push → instances/pick 命中；空推送 → 清空/empty。 */
    @Test
    void servicesTrackPushAndUpdateInstancesAndPick() {
        Fakes fakes = startFakes();
        fakes.rest().route("POST", "/v1/ns/instance", 200, "{}");
        initFacade(fakes);

        // 预先经 REST 真实注册一个实例（POST /v1/ns/instance）
        MiniNacos.client().naming().register("svc-a", "10.0.0.1", 8001);

        ServiceDirectory dir = MiniNacos.services(); // 缺省 namespace（public）
        // 只构造门面还不订阅：首次访问某服务名才建订阅
        assertThat(fakes.ws().framesOfType("service.subscribe")).isEmpty();

        // 首次访问建订阅：首批推送前 instances 为空列表、pick 为 empty
        assertThat(dir.instances("svc-a")).isEmpty();
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> !fakes.ws().framesOfType("service.subscribe").isEmpty());
        assertThat(dir.pick("svc-a")).isEmpty();

        // 服务端推送该实例 → instances 非空、pick 命中
        Instance inst = new Instance("10.0.0.1", 8001, 1.0, true, Map.of(), Instant.now());
        fakes.ws().pushService("public", "svc-a", List.of(inst));
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> !dir.instances("svc-a").isEmpty());
        assertThat(dir.instances("svc-a")).extracting(Instance::key)
                .containsExactly("10.0.0.1:8001");
        assertThat(dir.pick("svc-a")).isPresent();
        assertThat(dir.pick("svc-a").orElseThrow().key()).isEqualTo("10.0.0.1:8001");

        // 空列表推送 → instances 变空、pick empty
        fakes.ws().pushService("public", "svc-a", List.of());
        Awaitility.await().atMost(Duration.ofSeconds(5))
                .until(() -> dir.instances("svc-a").isEmpty());
        assertThat(dir.pick("svc-a")).isEmpty();
    }

    /** 未 init：内容级 get / group / services 一律抛 IllegalStateException。 */
    @Test
    void facadeMethodsRequireInit() {
        assertThat(MiniNacos.client()).isNull();
        assertThatThrownBy(() -> MiniNacos.get("get-e.yaml"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MiniNacos.get("ns", "g", "get-e.yaml"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MiniNacos.group("ns", "g"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> MiniNacos.services())
                .isInstanceOf(IllegalStateException.class);
    }
}
