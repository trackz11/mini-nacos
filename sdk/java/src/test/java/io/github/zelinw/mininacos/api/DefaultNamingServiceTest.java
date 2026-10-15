package io.github.zelinw.mininacos.api;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.session.Instance;
import io.github.zelinw.mininacos.session.Session;
import io.github.zelinw.mininacos.transport.Message;
import io.github.zelinw.mininacos.transport.Servers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** DefaultNamingService 的注册/心跳/重注册/注销/订阅（REST 部分用假服务端）。 */
class DefaultNamingServiceTest {

    private static final Duration AWAIT = Duration.ofSeconds(2);

    private FakeRestServer server;
    private ClientConfig config;
    private ScheduledExecutorService scheduler;
    private DefaultNamingService naming;

    @BeforeEach
    void start() {
        server = FakeRestServer.start();
        server.respond(r -> FakeRestServer.Response.empty(200));
        config = ClientConfig.builder()
                .serverAddr(server.address())
                .heartbeatInterval(Duration.ofMillis(100)) // 加快心跳便于测试
                .build();
        scheduler = Executors.newSingleThreadScheduledExecutor();
        naming = new DefaultNamingService(config,
                new HttpApi(new Servers(server.address()), "", null, Duration.ofSeconds(2)),
                null, scheduler);
    }

    @AfterEach
    void stop() {
        naming.stopAllHeartbeats();
        scheduler.shutdownNow();
        server.close();
    }

    private static JsonNode parse(byte[] json) {
        try {
            return Json.MAPPER.readTree(json);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    /** register 发 POST /v1/ns/instance（body 字段正确），随后按周期 PUT /v1/ns/beat。 */
    @Test
    void registerPostsInstanceThenBeatsPeriodically() {
        naming.register("svc", "10.0.0.1", 8080,
                RegisterOptions.builder().weight(2).metadata(Map.of("k1", "v1")).build());

        await().atMost(AWAIT).untilAsserted(
                () -> assertThat(server.count("POST", "/v1/ns/instance")).isEqualTo(1));
        JsonNode post = parse(server.all("POST", "/v1/ns/instance").get(0).body());
        assertThat(post.get("namespace").asText()).isEqualTo("public");
        assertThat(post.get("serviceName").asText()).isEqualTo("svc");
        assertThat(post.get("ip").asText()).isEqualTo("10.0.0.1");
        assertThat(post.get("port").asInt()).isEqualTo(8080);
        assertThat(post.get("weight").asDouble()).isEqualTo(2.0);
        assertThat(post.get("metadata").get("k1").asText()).isEqualTo("v1");

        // 心跳周期 100ms：2s 内至少两次 beat，且 beat body 与注册同形
        await().atMost(AWAIT).untilAsserted(
                () -> assertThat(server.count("PUT", "/v1/ns/beat")).isGreaterThanOrEqualTo(2));
        JsonNode beat = parse(server.all("PUT", "/v1/ns/beat").get(0).body());
        assertThat(beat.get("namespace").asText()).isEqualTo("public");
        assertThat(beat.get("serviceName").asText()).isEqualTo("svc");
        assertThat(beat.get("ip").asText()).isEqualTo("10.0.0.1");
        assertThat(beat.get("port").asInt()).isEqualTo(8080);
    }

    /** 心跳收 404 → 自动重新 POST /v1/ns/instance（§7.5），无需手动干预。 */
    @Test
    void beatNotFoundTriggersAutomaticReregister() {
        server.respond(r -> r.method().equals("PUT")
                ? FakeRestServer.Response.empty(404)
                : FakeRestServer.Response.empty(200));

        naming.register("svc", "10.0.0.1", 8080);

        await().atMost(AWAIT).untilAsserted(() ->
                assertThat(server.count("POST", "/v1/ns/instance")).isGreaterThanOrEqualTo(2));
        assertThat(server.count("PUT", "/v1/ns/beat")).isGreaterThanOrEqualTo(1);
    }

    /** deregister 发 DELETE /v1/ns/instance（带 body），对应心跳停止。 */
    @Test
    void deregisterDeletesInstanceAndStopsHeartbeat() {
        naming.register("svc", "10.0.0.1", 8080);
        await().atMost(AWAIT).untilAsserted(
                () -> assertThat(server.count("PUT", "/v1/ns/beat")).isGreaterThanOrEqualTo(2));

        naming.deregister("svc", "10.0.0.1", 8080); // stopBeat 先于 DELETE

        await().atMost(AWAIT).untilAsserted(
                () -> assertThat(server.count("DELETE", "/v1/ns/instance")).isEqualTo(1));
        FakeRestServer.Recorded del = server.all("DELETE", "/v1/ns/instance").get(0);
        assertThat(del.method()).isEqualTo("DELETE");
        assertThat(del.header("Content-Type")).isEqualTo("application/json");
        JsonNode body = parse(del.body());
        assertThat(body.get("namespace").asText()).isEqualTo("public");
        assertThat(body.get("serviceName").asText()).isEqualTo("svc");
        assertThat(body.get("ip").asText()).isEqualTo("10.0.0.1");
        assertThat(body.get("port").asInt()).isEqualTo(8080);

        // DELETE 已回包，说明 cancel 早已完成；以此时为基线，400ms（4 个心跳周期）内 beat 不再增加
        int beatsAtStop = server.count("PUT", "/v1/ns/beat");
        await().during(Duration.ofMillis(400)).atMost(AWAIT)
                .until(() -> server.count("PUT", "/v1/ns/beat") == beatsAtStop);
    }

    /** 同实例重复注册：先停旧心跳（用不同 metadata 区分新旧任务的 beat）。 */
    @Test
    void reregisterStopsPreviousHeartbeatTask() {
        naming.register("svc", "10.0.0.1", 8080,
                RegisterOptions.builder().metadata(Map.of("gen", "1")).build());
        await().atMost(AWAIT).untilAsserted(
                () -> assertThat(server.count("PUT", "/v1/ns/beat")).isGreaterThanOrEqualTo(2));
        int gen1Before = countBeatsWithGen("1");

        naming.register("svc", "10.0.0.1", 8080,
                RegisterOptions.builder().metadata(Map.of("gen", "2")).build());

        await().atMost(AWAIT).untilAsserted(
                () -> assertThat(server.count("POST", "/v1/ns/instance")).isEqualTo(2));
        await().pollDelay(Duration.ofMillis(500)).atMost(AWAIT).until(() -> true); // 等约 5 个周期

        // 旧任务已 cancel：gen=1 的 beat 至多再补记 1 次（cancel 时刻在途请求）；未停则应再多约 5 次
        assertThat(countBeatsWithGen("1")).isLessThanOrEqualTo(gen1Before + 1);
        assertThat(countBeatsWithGen("2")).isGreaterThanOrEqualTo(3); // 新任务在正常心跳
    }

    private int countBeatsWithGen(String gen) {
        return (int) server.all("PUT", "/v1/ns/beat").stream()
                .filter(r -> gen.equals(parse(r.body()).path("metadata").path("gen").asText()))
                .count();
    }

    /**
     * subscribe：经真实 Session 订阅，注入 service.push 后 Picker 更新且 onChanged 收到。
     * 注意：Session 当前是 stub（方法体抛 UnsupportedOperationException），本测试
     * 在 Session 实现落地前仅编译验证（与任务约定一致）。
     */
    @Test
    void subscribeReturnsPickerUpdatedBySessionPush() {
        RecordingTransport transport = new RecordingTransport();
        Session session = new Session(transport);
        DefaultNamingService namingWithSession = new DefaultNamingService(config,
                new HttpApi(new Servers(server.address()), "", null, Duration.ofSeconds(2)),
                session, scheduler);

        List<List<Instance>> onChanged = new ArrayList<>();
        Picker picker = namingWithSession.subscribe("svc", onChanged::add);

        // 订阅帧已发出（Session 登记后立即 send service.subscribe）
        assertThat(picker.instances()).isEmpty(); // 首个推送前列表为空
        assertThat(transport.sent).anySatisfy(m -> assertThat(m.type).isEqualTo("service.subscribe"));

        // 构造 service.push 帧（负载与 Go servicePushData 同形：namespace/serviceName/instances）
        var data = Json.MAPPER.createObjectNode();
        data.put("namespace", "public");
        data.put("serviceName", "svc");
        var insts = data.putArray("instances");
        insts.addObject().put("ip", "10.0.0.1").put("port", 8001).put("weight", 1.0).put("healthy", true);
        insts.addObject().put("ip", "10.0.0.2").put("port", 8002).put("weight", 2.0).put("healthy", true);
        transport.push(new Message("service.push", 7, data));

        await().atMost(AWAIT).untilAsserted(() -> assertThat(picker.instances()).hasSize(2));
        assertThat(onChanged).hasSize(1);
        assertThat(onChanged.get(0)).hasSize(2);
        assertThat(picker.instances()).extracting(i -> i.ip)
                .containsExactly("10.0.0.1", "10.0.0.2");

        namingWithSession.stopAllHeartbeats();
    }
}
