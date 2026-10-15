package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.transport.Servers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** DefaultConfigService 的 get：查询串拼装、空参缺省值与 Config 解码。 */
class DefaultConfigServiceTest {

    private FakeRestServer server;
    private DefaultConfigService service;

    @BeforeEach
    void start() {
        server = FakeRestServer.start();
        server.respond(r -> FakeRestServer.Response.json(200,
                "{\"namespace\":\"ns1\",\"group\":\"g1\",\"dataId\":\"d1\","
                        + "\"content\":\"hello=world\",\"digest\":\"dg-1\",\"format\":\"properties\"}"));
        ClientConfig config = ClientConfig.builder().serverAddr(server.address()).build();
        // session 仅 listen/unlisten 使用，get 不经过（传 null）
        service = new DefaultConfigService(config,
                new HttpApi(new Servers(server.address()), "", null, Duration.ofSeconds(5)), null);
    }

    @AfterEach
    void stop() {
        server.close();
    }

    @Test
    void getDecodesConfigAndSendsQuery() {
        Config cfg = service.get("ns1", "g1", "d1");

        assertThat(cfg.namespace).isEqualTo("ns1");
        assertThat(cfg.group).isEqualTo("g1");
        assertThat(cfg.dataId).isEqualTo("d1");
        assertThat(cfg.content).isEqualTo("hello=world");
        assertThat(cfg.digest).isEqualTo("dg-1");
        assertThat(cfg.format).isEqualTo("properties");

        assertThat(server.requests).hasSize(1);
        FakeRestServer.Recorded r = server.requests.get(0);
        assertThat(r.method()).isEqualTo("GET");
        assertThat(r.path()).isEqualTo("/v1/cs/config?namespace=ns1&group=g1&dataId=d1");
    }

    /** 空参取缺省：namespace=public（ClientConfig 缺省）、group=DEFAULT_GROUP。 */
    @Test
    void emptyParamsFallBackToClientDefaults() {
        service.get("d2");

        assertThat(server.requests).hasSize(1);
        assertThat(server.requests.get(0).method()).isEqualTo("GET");
        assertThat(server.requests.get(0).path())
                .isEqualTo("/v1/cs/config?namespace=public&group=DEFAULT_GROUP&dataId=d2");
    }

    /** 查询串按 UTF-8 百分号/表单编码（空格 → +，对应 Go url.Values.Encode）。 */
    @Test
    void queryValuesAreFormUrlEncoded() {
        service.get("ns with space", "g&x=1", "app/config");

        assertThat(server.requests).hasSize(1);
        assertThat(server.requests.get(0).path()).isEqualTo(
                "/v1/cs/config?namespace=ns+with+space&group=g%26x%3D1&dataId=app%2Fconfig");
    }
}
