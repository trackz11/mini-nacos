package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.HttpStatusException;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.NotFoundException;
import io.github.zelinw.mininacos.transport.Servers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** HttpApi 的 REST 行为：请求头/body、状态码映射、按地址轮换重试。 */
class HttpApiTest {

    private final List<FakeRestServer> servers = new ArrayList<>();

    private FakeRestServer start() {
        FakeRestServer s = FakeRestServer.start();
        servers.add(s);
        return s;
    }

    @AfterEach
    void stopServers() {
        servers.forEach(FakeRestServer::close);
    }

    @Test
    void postCarriesBearerHeaderAndJsonBody() {
        FakeRestServer server = start();
        HttpApi api = new HttpApi(new Servers(server.address()), "tok-123", null, Duration.ofSeconds(5));

        api.post("/v1/ns/instance", Map.of("serviceName", "svc", "ip", "10.0.0.1", "port", 8080));

        await().atMost(Duration.ofSeconds(2)).untilAsserted(
                () -> assertThat(server.requests).hasSize(1));
        FakeRestServer.Recorded r = server.requests.get(0);
        assertThat(r.method()).isEqualTo("POST");
        assertThat(r.path()).isEqualTo("/v1/ns/instance");
        assertThat(r.header("Authorization")).isEqualTo("Bearer tok-123");
        assertThat(r.header("Content-Type")).isEqualTo("application/json");
        var body = parse(r.body());
        assertThat(body.get("serviceName").asText()).isEqualTo("svc");
        assertThat(body.get("ip").asText()).isEqualTo("10.0.0.1");
        assertThat(body.get("port").asInt()).isEqualTo(8080);
    }

    @Test
    void notFoundMapsToNotFoundExceptionWithoutRetry() {
        FakeRestServer server = start();
        server.respond(r -> FakeRestServer.Response.empty(404));
        HttpApi api = new HttpApi(new Servers(server.address()), "", null, Duration.ofSeconds(5));
        String path = "/v1/cs/config?namespace=ns&group=g&dataId=d";

        assertThatThrownBy(() -> api.get(path, Config.class))
                .isInstanceOf(NotFoundException.class)
                .hasMessageContaining("GET")
                .hasMessageContaining(path);
        assertThat(server.requests).hasSize(1); // 404 绝不重试
    }

    @Test
    void serverErrorMapsToHttpStatusExceptionWithoutRetry() {
        FakeRestServer server = start();
        server.respond(r -> FakeRestServer.Response.json(500, "boom"));
        HttpApi api = new HttpApi(new Servers(server.address()), "", null, Duration.ofSeconds(5));

        assertThatThrownBy(() -> api.post("/v1/ns/instance", Map.of("ip", "10.0.0.1")))
                .isInstanceOfSatisfying(HttpStatusException.class, e -> {
                    assertThat(e.status).isEqualTo(500);
                    assertThat(e.method).isEqualTo("POST");
                    assertThat(e.path).isEqualTo("/v1/ns/instance");
                    assertThat(e.body).isEqualTo("boom");
                });
        assertThat(server.requests).hasSize(1); // 单地址：500 不重试
    }

    @Test
    void serviceUnavailableFailsOverToBackupServer() {
        FakeRestServer first = start();
        FakeRestServer second = start();
        first.respond(r -> FakeRestServer.Response.empty(503)); // no leader
        second.respond(r -> FakeRestServer.Response.json(200, "{}"));
        HttpApi api = new HttpApi(new Servers(first.address(), second.address()), "", null, Duration.ofSeconds(5));

        api.post("/v1/ns/instance", Map.of("ip", "10.0.0.1")); // 成功换址重试

        await().atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertThat(first.requests).hasSize(1);  // 第一地址只被打一次（503 后轮换）
            assertThat(second.requests).hasSize(1); // 第二地址重试成功
        });
    }

    @Test
    void getDecodesJsonBody() {
        FakeRestServer server = start();
        server.respond(r -> FakeRestServer.Response.json(200,
                "{\"namespace\":\"ns\",\"group\":\"g\",\"dataId\":\"d\","
                        + "\"content\":\"hello\",\"digest\":\"dg-1\",\"format\":\"properties\"}"));
        HttpApi api = new HttpApi(new Servers(server.address()), "", null, Duration.ofSeconds(5));

        Config cfg = api.get("/v1/cs/config?namespace=ns&group=g&dataId=d", Config.class);

        assertThat(cfg.namespace).isEqualTo("ns");
        assertThat(cfg.group).isEqualTo("g");
        assertThat(cfg.dataId).isEqualTo("d");
        assertThat(cfg.content).isEqualTo("hello");
        assertThat(cfg.digest).isEqualTo("dg-1");
        assertThat(cfg.format).isEqualTo("properties");
    }

    @Test
    void deleteCarriesJsonBody() {
        FakeRestServer server = start();
        server.respond(r -> FakeRestServer.Response.json(200, "{}"));
        HttpApi api = new HttpApi(new Servers(server.address()), "", null, Duration.ofSeconds(5));

        api.delete("/v1/ns/instance", Map.of("serviceName", "svc", "ip", "10.0.0.1", "port", 8080));

        await().atMost(Duration.ofSeconds(2)).untilAsserted(
                () -> assertThat(server.requests).hasSize(1));
        FakeRestServer.Recorded r = server.requests.get(0);
        assertThat(r.method()).isEqualTo("DELETE");
        assertThat(r.header("Content-Type")).isEqualTo("application/json");
        var body = parse(r.body());
        assertThat(body.get("serviceName").asText()).isEqualTo("svc");
        assertThat(body.get("port").asInt()).isEqualTo(8080);
    }

    /** readTree 的 IOException 包装（测试内不会发生）。 */
    private static com.fasterxml.jackson.databind.JsonNode parse(byte[] json) {
        try {
            return Json.MAPPER.readTree(json);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
