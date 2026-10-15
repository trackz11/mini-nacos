package io.github.zelinw.mininacos.testinfra;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.session.Instance;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;

/**
 * 测试用 WS 服务端：单端口双协议「前门」。收集客户端发来的文本帧（解析为 JSON 树），
 * 并支持向全部连接组播 config.push / service.push 帧。
 *
 * <p><b>为什么不用 org.java-websocket 的 WebSocketServer：</b>门面把 HTTP 与 WS 装配到
 * 同一个 Servers 轮换器上（Go 参照 client.go 同构），dial 成功的地址会被 REST 复用；
 * 而 Java-WebSocket 对非升级请求硬编码回 HTTP 404（"404 WebSocket Upgrade Failure"，实测确认），
 * HttpApi 契约 404 属业务错误绝不重试——双端口拓扑下 create 之后的第一个 REST 调用
 * 必然落在 WS 端口而失败。Go 参照测试同样用单端口同服 REST + /ws（naming_test.go fakeNacos）。
 * 因此这里用裸 ServerSocket 自带 RFC6455 帧编解码（客户端→服务端掩码、服务端→客户端不掩码），
 * 非 WS 的普通 HTTP 请求则原样桥接到 {@link FakeRestServer}（路由与请求记录都在那边）。
 *
 * <p>用法：{@code rest.start(); ws.start(); MiniNacosClient.create(...serverAddr = ws.addr())...}。
 * WS 侧支持 text/ping/close 帧（ping 回 pong、close 回关）；不支持分片帧与二进制帧（测试用不到）。
 */
public final class FakeWsServer implements AutoCloseable {

    private static final String WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    private static final long AWAIT_TIMEOUT_MS = 5_000;

    /** JDK HttpClient 禁止显式设置的头；桥接转发时跳过（进站请求可能带 h2c 升级头）。 */
    private static final Set<String> RESTRICTED_HEADERS = Set.of(
            "host", "content-length", "connection", "upgrade", "http2-settings",
            "expect", "transfer-encoding");

    private final FakeRestServer rest;
    private final ServerSocket frontDoor;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    /** 桥接用客户端：固定 HTTP/1.1（不发 h2c 升级头）。 */
    private final HttpClient bridge = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
    /** 收到的全部文本帧（含订阅与 ack），已解析为 JSON 树。 */
    private final List<JsonNode> frames = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<WsConn> connections = new CopyOnWriteArrayList<>();
    private final AtomicLong seq = new AtomicLong();

    /** 挂到 rest 上（REST 请求桥接目标）；bind 127.0.0.1:0。 */
    public FakeWsServer(FakeRestServer rest) {
        this.rest = Objects.requireNonNull(rest);
        try {
            frontDoor = new ServerSocket(0, 64, InetAddress.getByName("127.0.0.1"));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 开始监听；须在 rest.start() 之后调用（桥接需要其端口在线）。 */
    public void start() {
        executor.submit(() -> {
            while (!frontDoor.isClosed()) {
                try {
                    Socket s = frontDoor.accept();
                    executor.submit(() -> serve(s));
                } catch (IOException e) {
                    break; // close() 关闭监听套接字导致，正常退出
                }
            }
        });
    }

    /** 绑定端口。 */
    public int port() {
        return frontDoor.getLocalPort();
    }

    /** "host:port" 形态地址：测试把它同时作为 REST 与 WS 地址喂给 ClientConfig。 */
    public String addr() {
        return "127.0.0.1:" + port();
    }

    /** 当前打开的 WS 连接数。 */
    public int connectionCount() {
        return connections.size();
    }

    /** 等待至少 n 条 WS 连接建立（create 返回即已 dial 成功，一般用于消除微小竞态）。 */
    public void awaitConnections(int n) {
        await(() -> connections.size() >= n, n + " ws connections");
    }

    /** 收到的全部文本帧（按到达顺序；解析失败的原样包成 TextNode）。 */
    public List<JsonNode> frames() {
        return List.copyOf(frames);
    }

    /** 收到的指定 type 的帧（信封 type 字段）。 */
    public List<JsonNode> framesOfType(String type) {
        return frames.stream().filter(f -> type.equals(f.path("type").asText())).toList();
    }

    /** 等待收到至少一条指定 type 的帧（确定性断言「推送已被会话消费」用）。 */
    public JsonNode awaitFrameOfType(String type) {
        await(() -> !framesOfType(type).isEmpty(), "frame " + type);
        return framesOfType(type).get(0);
    }

    /** 向全部连接组播一条 config.push 帧（帧负载：namespace/group/dataId/digest/content），返回帧 seq。 */
    public long pushConfig(String namespace, String group, String dataId, String digest, String content) {
        ObjectNode data = Json.MAPPER.createObjectNode();
        data.put("namespace", namespace)
                .put("group", group)
                .put("dataId", dataId)
                .put("digest", digest)
                .put("content", content);
        return broadcast("config.push", data);
    }

    /**
     * 向全部连接组播一条 service.push 帧（帧负载：namespace/serviceName/instances，
     * instances 经 Json.MAPPER 序列化，registeredAt 为 ISO-8601 字符串），返回帧 seq。
     */
    public long pushService(String namespace, String serviceName, List<Instance> instances) {
        ObjectNode data = Json.MAPPER.createObjectNode();
        data.put("namespace", namespace).put("serviceName", serviceName);
        data.set("instances", Json.MAPPER.valueToTree(instances));
        return broadcast("service.push", data);
    }

    @Override
    public void close() {
        try {
            frontDoor.close();
        } catch (IOException ignored) {
            // 关闭监听套接字的异常无需处理
        }
        for (WsConn c : connections) {
            c.closeQuietly();
        }
        executor.shutdownNow();
    }

    // ---------- 内部：连接分发 ----------

    private void serve(Socket raw) {
        try {
            raw.setTcpNoDelay(true);
            InputStream in = new BufferedInputStream(raw.getInputStream());
            String[] head = readHead(in);
            if (head == null || head.length == 0) {
                closeQuietly(raw);
                return;
            }
            Map<String, String> headers = parseHeaders(head);
            String[] line = head[0].split(" ");
            if (line.length < 2) {
                closeQuietly(raw);
                return;
            }
            if (headers.containsKey("sec-websocket-key")) {
                serveWs(raw, in, headers.get("sec-websocket-key"));
            } else {
                byte[] body = readBody(in, headers);
                bridge(line[0], line[1], headers, body, raw);
            }
        } catch (Exception e) {
            System.err.println("[FakeWsServer] serve failed: " + e);
            closeQuietly(raw);
        }
    }

    /** WS 升级 + 帧循环；连接先登记再回 101，保证 dial 返回时已可收到广播。 */
    private void serveWs(Socket raw, InputStream in, String key) throws Exception {
        String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1")
                .digest((key + WS_GUID).getBytes(StandardCharsets.US_ASCII)));
        WsConn conn = new WsConn(raw);
        connections.add(conn);
        try {
            conn.writeRaw("HTTP/1.1 101 Switching Protocols\r\n"
                    + "Upgrade: websocket\r\n"
                    + "Connection: Upgrade\r\n"
                    + "Sec-WebSocket-Accept: " + accept + "\r\n\r\n");
            while (true) {
                int b0 = in.read();
                if (b0 < 0) {
                    break;
                }
                int b1 = in.read();
                if (b1 < 0) {
                    break;
                }
                long len = b1 & 0x7FL;
                if (len == 126) {
                    len = ((in.read() & 0xFF) << 8) | (in.read() & 0xFF);
                } else if (len == 127) {
                    len = 0;
                    for (int i = 0; i < 8; i++) {
                        len = (len << 8) | (in.read() & 0xFF);
                    }
                }
                boolean masked = (b1 & 0x80) != 0;
                byte[] mask = masked ? in.readNBytes(4) : null;
                byte[] payload = in.readNBytes((int) len);
                if (mask != null) {
                    for (int i = 0; i < payload.length; i++) {
                        payload[i] ^= mask[i % 4];
                    }
                }
                int opcode = b0 & 0x0F;
                if (opcode == 0x1) { // 文本帧：记录
                    frames.add(parseFrame(payload));
                } else if (opcode == 0x8) { // close：回关并结束
                    conn.sendFrame(0x8, payload.length >= 2 ? new byte[]{payload[0], payload[1]} : new byte[0]);
                    break;
                } else if (opcode == 0x9) { // ping → pong（同负载）
                    conn.sendFrame(0xA, payload);
                }
                // binary/pong/continuation：测试场景用不到，忽略
            }
        } finally {
            connections.remove(conn);
            conn.closeQuietly();
        }
    }

    /** 非 WS 的普通 HTTP 请求：转发给 FakeRestServer，再把状态与响应体写回（Connection: close）。 */
    private void bridge(String method, String target, Map<String, String> headers,
                        byte[] body, Socket raw) throws Exception {
        try {
            HttpRequest.Builder rb = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + rest.port() + target));
            for (Map.Entry<String, String> e : headers.entrySet()) {
                if (RESTRICTED_HEADERS.contains(e.getKey())) {
                    continue;
                }
                rb.header(e.getKey(), e.getValue());
            }
            rb.timeout(Duration.ofSeconds(10))
                    .method(method, body.length > 0
                            ? HttpRequest.BodyPublishers.ofByteArray(body)
                            : HttpRequest.BodyPublishers.noBody());
            HttpResponse<byte[]> resp = bridge.send(rb.build(), HttpResponse.BodyHandlers.ofByteArray());
            OutputStream out = raw.getOutputStream();
            String head = "HTTP/1.1 " + resp.statusCode() + " OK\r\n"
                    + "Content-Type: " + resp.headers().firstValue("content-type").orElse("application/json") + "\r\n"
                    + "Content-Length: " + resp.body().length + "\r\n"
                    + "Connection: close\r\n\r\n";
            out.write(head.getBytes(StandardCharsets.US_ASCII));
            out.write(resp.body());
            out.flush();
        } finally {
            closeQuietly(raw);
        }
    }

    private long broadcast(String type, JsonNode data) {
        ObjectNode envelope = Json.MAPPER.createObjectNode();
        envelope.put("type", type);
        long frameSeq = seq.incrementAndGet();
        envelope.put("seq", frameSeq);
        envelope.set("data", data);
        byte[] payload;
        try {
            payload = Json.MAPPER.writeValueAsBytes(envelope);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        for (WsConn c : connections) {
            c.sendFrame(0x1, payload);
        }
        return frameSeq;
    }

    // ---------- 内部：极简 HTTP 头解析（桥接用） ----------

    /** 读取请求头直到 \r\n\r\n；流结束返回 null。 */
    private static String[] readHead(InputStream in) throws IOException {
        StringBuilder sb = new StringBuilder();
        while (true) {
            int c = in.read();
            if (c < 0) {
                return null;
            }
            sb.append((char) c);
            if (sb.length() >= 4 && sb.substring(sb.length() - 4).equals("\r\n\r\n")) {
                break;
            }
            if (sb.length() > 65536) {
                return null;
            }
        }
        return sb.toString().split("\r\n");
    }

    private static Map<String, String> parseHeaders(String[] lines) {
        Map<String, String> headers = new ConcurrentHashMap<>();
        for (int i = 1; i < lines.length; i++) {
            int idx = lines[i].indexOf(':');
            if (idx > 0) {
                headers.put(lines[i].substring(0, idx).trim().toLowerCase(Locale.ROOT),
                        lines[i].substring(idx + 1).trim());
            }
        }
        return headers;
    }

    private static byte[] readBody(InputStream in, Map<String, String> headers) throws IOException {
        long len = headers.containsKey("content-length")
                ? Long.parseLong(headers.get("content-length")) : 0;
        return in.readNBytes((int) len);
    }

    private static JsonNode parseFrame(byte[] payload) {
        try {
            return Json.MAPPER.readTree(payload);
        } catch (IOException e) {
            return Json.MAPPER.getNodeFactory().textNode(new String(payload, StandardCharsets.UTF_8));
        }
    }

    private static void closeQuietly(Socket s) {
        try {
            s.close();
        } catch (IOException ignored) {
            // 测试基建，关闭异常无需处理
        }
    }

    /** 每 10ms 轮询条件直至满足；超时抛 AssertionError。 */
    private static void await(BooleanSupplier cond, String what) {
        long deadline = System.currentTimeMillis() + AWAIT_TIMEOUT_MS;
        while (System.currentTimeMillis() < deadline) {
            if (cond.getAsBoolean()) {
                return;
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError("interrupted while waiting for " + what);
            }
        }
        throw new AssertionError("timeout waiting for " + what);
    }

    /** 一条 WS 连接：串行写侧（避免并发帧交织）+ 静默关闭。 */
    private static final class WsConn {

        private final Socket socket;
        private final OutputStream out;

        WsConn(Socket socket) throws IOException {
            this.socket = socket;
            this.out = socket.getOutputStream();
        }

        /** 写原始字节（101 握手响应）。 */
        synchronized void writeRaw(String text) throws IOException {
            out.write(text.getBytes(StandardCharsets.US_ASCII));
            out.flush();
        }

        /** 发送一帧（服务端→客户端不掩码）；连接已断则忽略，由读循环回收。 */
        synchronized void sendFrame(int opcode, byte[] payload) {
            try {
                out.write(0x80 | opcode);
                if (payload.length < 126) {
                    out.write(payload.length);
                } else if (payload.length < 65536) {
                    out.write(126);
                    out.write(payload.length >>> 8);
                    out.write(payload.length & 0xFF);
                } else {
                    out.write(127);
                    for (int i = 7; i >= 0; i--) {
                        out.write((payload.length >>> (8 * i)) & 0xFF);
                    }
                }
                out.write(payload);
                out.flush();
            } catch (IOException ignored) {
                // 连接已断：读循环负责回收
            }
        }

        void closeQuietly() {
            FakeWsServer.closeQuietly(socket);
        }
    }
}
