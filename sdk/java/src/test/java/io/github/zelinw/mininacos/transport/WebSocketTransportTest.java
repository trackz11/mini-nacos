package io.github.zelinw.mininacos.transport;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.MiniNacosException;
import io.github.zelinw.mininacos.TransportClosedException;
import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * WebSocketTransport 集成测试：Java-WebSocket 起本地 fake 服务端，全部用极小时长参数
 * （退避 100ms~400ms、ping 关闭、写/握手超时 2s）避免慢测。
 */
class WebSocketTransportTest {

    private FakeServer server;
    private WebSocketTransport transport;

    @AfterEach
    void tearDown() throws InterruptedException {
        if (transport != null) {
            transport.close();
        }
        if (server != null) {
            server.stop(0);
        }
    }

    // ---------- 用例 ----------

    @Test
    void dialSendAndReceiveFrame() throws Exception {
        server = startServer();
        transport = new WebSocketTransport(testConfig("127.0.0.1:" + server.getPort(), "", false));
        transport.dial();

        // send 帧：服务端收到 {"type","seq","data"} 信封
        JsonNode data = Json.MAPPER.readTree("{\"ns\":\"public\",\"dataId\":\"app.yaml\"}");
        transport.send(new Message("config.subscribe", 7, data));
        await().atMost(Duration.ofSeconds(5)).until(() -> !server.received.isEmpty());
        JsonNode got = Json.MAPPER.readTree(server.received.get(0));
        assertEquals("config.subscribe", got.get("type").asText());
        assertEquals(7, got.get("seq").asLong());
        assertEquals("public", got.get("data").get("ns").asText());

        // 服务端下发 JSON 帧：incoming() 取到等值 Message
        server.connections.get(0).send("{\"type\":\"config.push\",\"seq\":8,\"data\":{\"v\":1}}");
        Message m = transport.incoming().poll(2, TimeUnit.SECONDS);
        assertNotNull(m, "应在超时内取到服务端推送帧");
        assertEquals("config.push", m.type);
        assertEquals(8, m.seq);
        assertEquals(1, m.data.get("v").asInt());
    }

    @Test
    void tokenAppendedToDialUri() {
        server = startServer();
        String token = "a b&c=d"; // 含需 URL 编码的字符
        transport = new WebSocketTransport(testConfig("127.0.0.1:" + server.getPort(), token, false));
        transport.dial();
        await().atMost(Duration.ofSeconds(5)).until(() -> !server.connections.isEmpty());
        String descriptor = server.connections.get(0).getResourceDescriptor();
        assertEquals("/ws?token=" + URLEncoder.encode(token, StandardCharsets.UTF_8), descriptor);
    }

    @Test
    void reconnectsAfterServerClosesConnection() throws Exception {
        server = startServer();
        transport = new WebSocketTransport(testConfig("127.0.0.1:" + server.getPort(), "", false));
        transport.dial();
        AtomicBoolean reconnected = new AtomicBoolean(false);
        transport.onReconnect(() -> reconnected.set(true));

        await().atMost(Duration.ofSeconds(5)).until(() -> !server.connections.isEmpty());

        // 服务端主动踢掉连接 → 客户端自动重连成功
        for (WebSocket conn : server.connections) {
            conn.close(1000, "kick");
        }
        await().atMost(Duration.ofSeconds(5)).untilTrue(reconnected);
        await().atMost(Duration.ofSeconds(5)).until(() -> server.connCount.get() >= 2);

        // 重连后再 send：服务端在新连接上收到帧
        int framesBefore = server.received.size();
        transport.send(new Message("service.subscribe", 2, Json.MAPPER.readTree("{}")));
        await().atMost(Duration.ofSeconds(5)).until(() -> server.received.size() > framesBefore);
        JsonNode got = Json.MAPPER.readTree(server.received.get(server.received.size() - 1));
        assertEquals("service.subscribe", got.get("type").asText());
        assertEquals(2, got.get("seq").asLong());
    }

    @Test
    void closeIsIdempotentAndRejectsSend() {
        server = startServer();
        transport = new WebSocketTransport(testConfig("127.0.0.1:" + server.getPort(), "", false));
        transport.dial();
        transport.close();
        assertTrue(transport.isClosed());
        assertThrows(TransportClosedException.class,
                () -> transport.send(new Message("x", 1, null)));
        assertDoesNotThrow(transport::close); // close 幂等不抛
    }

    @Test
    void dialFailureThrowsWithoutRetryThread() throws Exception {
        int port;
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort(); // 取后即关：一个当前无人监听的端口
        }
        long wsThreadsBefore = countWsThreads();
        transport = new WebSocketTransport(testConfig("127.0.0.1:" + port, "", false));
        MiniNacosException err = assertThrows(MiniNacosException.class, transport::dial);
        assertFalse(err instanceof TransportClosedException, "应抛拨号失败而非关闭类异常");
        assertFalse(transport.isClosed());
        assertEquals(wsThreadsBefore, countWsThreads(), "retryForever=false 不应产生重试线程");
        assertDoesNotThrow(transport::close); // close 幂等；后台线程全守护，进程可退
        assertTrue(transport.isClosed());
    }

    // ---------- 辅助 ----------

    /** 极小时长测试参数：退避 100ms~400ms、ping 关闭、写/握手超时 2s。 */
    private static WSConfig testConfig(String addr, String token, boolean retryForever) {
        return new WSConfig(addr, null, token,
                Duration.ofMillis(100), Duration.ofMillis(400), Duration.ZERO,
                0.2, null, retryForever, Duration.ofSeconds(2));
    }

    /** 起 fake 服务端：bind 端口 0 取 ephemeral，Awaitility 等待就绪。 */
    private static FakeServer startServer() {
        FakeServer s = new FakeServer();
        s.start();
        await().atMost(Duration.ofSeconds(5)).until(() -> s.getPort() != 0);
        return s;
    }

    private static long countWsThreads() {
        return Thread.getAllStackTraces().keySet().stream()
                .filter(t -> t.getName().startsWith("mininacos-ws-"))
                .count();
    }

    /** 测试用 fake 服务端：记录收到的帧与连接，用例可主动下发帧 / 踢连接。 */
    private static final class FakeServer extends WebSocketServer {

        final List<String> received = new CopyOnWriteArrayList<>();
        final List<WebSocket> connections = new CopyOnWriteArrayList<>();
        final AtomicInteger connCount = new AtomicInteger();

        FakeServer() {
            super(new InetSocketAddress("127.0.0.1", 0));
        }

        @Override
        public void onOpen(WebSocket conn, ClientHandshake handshake) {
            connections.add(conn);
            connCount.incrementAndGet();
        }

        @Override
        public void onClose(WebSocket conn, int code, String reason, boolean remote) {
            connections.remove(conn);
        }

        @Override
        public void onMessage(WebSocket conn, String message) {
            received.add(message);
        }

        @Override
        public void onError(WebSocket conn, Exception ex) {
            // 测试不关心服务端异常
        }

        @Override
        public void onStart() {
            // 就绪检测走 getPort() 轮询
        }
    }
}
