package io.github.zelinw.mininacos.testinfra;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.github.zelinw.mininacos.Json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 测试用 REST 服务端（com.sun.net.httpserver）：按 (method, path) 注册 JSON 响应，
 * 记录全部收到的请求。bind 127.0.0.1:0（随机端口）。
 *
 * <p>注意必须显式 {@link #start()}；关闭用 {@link #close()}（stop + 停 executor）。
 * executor 用独立线程池：门面/桥接的请求才不会互相饿死。
 */
public final class FakeRestServer implements AutoCloseable {

    /** 一次被记录的请求：方法、路径（不含查询串）、原始查询串、请求头（同名取首值、键不区分大小写）、UTF-8 body。 */
    public record RecordedRequest(String method, String path, String query,
                                  Map<String, String> headers, String body) {
    }

    private record Route(int status, byte[] body) {
    }

    private final HttpServer server;
    private final ExecutorService executor = Executors.newCachedThreadPool();
    private final Map<String, Route> routes = new ConcurrentHashMap<>();
    private final List<RecordedRequest> requests = new CopyOnWriteArrayList<>();

    public FakeRestServer() {
        try {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        server.setExecutor(executor);
        server.createContext("/", this::handle);
    }

    /** 注册路由（200 + JSON 文本响应）。 */
    public void route(String method, String path, String jsonBody) {
        route(method, path, 200, jsonBody);
    }

    /** 注册路由（自定义状态码 + JSON 文本响应）。 */
    public void route(String method, String path, int status, String jsonBody) {
        routes.put(key(method, path), new Route(status, jsonBody.getBytes(StandardCharsets.UTF_8)));
    }

    /** 注册路由（200 + 任意对象经 Json.MAPPER 序列化为 JSON 响应）。 */
    public void route(String method, String path, Object jsonBody) {
        try {
            route(method, path, 200, Json.MAPPER.writeValueAsString(jsonBody));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** 开始监听。 */
    public void start() {
        server.start();
    }

    /** 绑定端口（构造后即可读，无需 start）。 */
    public int port() {
        return server.getAddress().getPort();
    }

    /** "host:port" 形态地址（与 ClientConfig.serverAddr 同形态）。 */
    public String addr() {
        return "127.0.0.1:" + port();
    }

    /** 全部被记录的请求（按到达顺序）。 */
    public List<RecordedRequest> requests() {
        return List.copyOf(requests);
    }

    /** 指定 (method, path) 的被记录请求（按到达顺序）。 */
    public List<RecordedRequest> requests(String method, String path) {
        return requests.stream()
                .filter(r -> r.method().equals(method) && r.path().equals(path))
                .toList();
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }

    private void handle(HttpExchange ex) throws IOException {
        try {
            byte[] body = ex.getRequestBody().readAllBytes();
            Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            for (Map.Entry<String, List<String>> e : ex.getRequestHeaders().entrySet()) {
                headers.put(e.getKey(), e.getValue().isEmpty() ? "" : e.getValue().get(0));
            }
            requests.add(new RecordedRequest(ex.getRequestMethod(), ex.getRequestURI().getPath(),
                    ex.getRequestURI().getRawQuery(), Collections.unmodifiableMap(headers),
                    new String(body, StandardCharsets.UTF_8)));
            Route route = routes.get(key(ex.getRequestMethod(), ex.getRequestURI().getPath()));
            byte[] resp = route != null ? route.body()
                    : ("{\"err\":\"no route: " + ex.getRequestMethod() + " " + ex.getRequestURI().getPath() + "\"}")
                    .getBytes(StandardCharsets.UTF_8);
            int status = route != null ? route.status() : 404;
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.sendResponseHeaders(status, resp.length == 0 ? -1 : resp.length);
            if (resp.length > 0) {
                ex.getResponseBody().write(resp);
            }
        } finally {
            ex.close();
        }
    }

    private static String key(String method, String path) {
        return Objects.requireNonNull(method) + " " + Objects.requireNonNull(path);
    }
}
