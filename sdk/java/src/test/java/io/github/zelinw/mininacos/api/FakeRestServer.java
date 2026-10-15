package io.github.zelinw.mininacos.api;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * 测试用假 mini-nacos REST 服务端（com.sun.net.httpserver）：bind 127.0.0.1 随机端口，
 * 记录每个请求（方法 / 路径含查询串 / 头 / body），按可注入的 {@link Responder} 响应。
 */
final class FakeRestServer implements AutoCloseable {

    /** 一次被记录的请求；path 为 "路径?查询串" 原样串。 */
    record Recorded(String method, String path, Map<String, List<String>> headers, byte[] body) {

        /** 取第一个请求头值（Headers 大小写不敏感）。 */
        String header(String name) {
            List<String> v = headers.get(name);
            return v == null || v.isEmpty() ? null : v.get(0);
        }
    }

    /** 响应。 */
    record Response(int status, byte[] body) {

        static Response json(int status, String body) {
            return new Response(status, body.getBytes(StandardCharsets.UTF_8));
        }

        static Response empty(int status) {
            return new Response(status, new byte[0]);
        }
    }

    /** 按请求决定响应。 */
    interface Responder {
        Response respond(Recorded request);
    }

    private final HttpServer server;
    private final ExecutorService executor = Executors.newFixedThreadPool(4);
    private volatile Responder responder = r -> Response.empty(200);

    /** 全部已记录请求（服务端线程写入）。 */
    final List<Recorded> requests = Collections.synchronizedList(new ArrayList<>());

    private FakeRestServer(HttpServer server) {
        this.server = server;
        server.setExecutor(executor);
    }

    static FakeRestServer start() {
        try {
            HttpServer s = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            FakeRestServer fake = new FakeRestServer(s);
            s.createContext("/", exchange -> handle(fake, exchange));
            s.start();
            return fake;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void handle(FakeRestServer fake, HttpExchange exchange) {
        Recorded r;
        try {
            byte[] body = exchange.getRequestBody().readAllBytes();
            r = new Recorded(exchange.getRequestMethod(), exchange.getRequestURI().toString(),
                    exchange.getRequestHeaders(), body);
        } catch (IOException e) {
            exchange.close(); // 客户端提前断开，忽略
            return;
        }
        fake.requests.add(r);
        Response resp;
        try {
            resp = fake.responder.respond(r);
        } catch (RuntimeException e) {
            resp = Response.empty(500);
        }
        try {
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(resp.status(), resp.body().length == 0 ? -1 : resp.body().length);
            if (resp.body().length > 0) {
                exchange.getResponseBody().write(resp.body());
            }
        } catch (IOException ignored) {
            // 客户端提前断开，忽略
        } finally {
            exchange.close();
        }
    }

    /** 形如 "127.0.0.1:port" 的服务地址（可直填 ClientConfig.serverAddr）。 */
    String address() {
        return "127.0.0.1:" + server.getAddress().getPort();
    }

    /** 注入响应逻辑。 */
    void respond(Responder responder) {
        this.responder = responder;
    }

    /** method + 路径前缀（含查询串前缀）的请求计数。 */
    int count(String method, String pathPrefix) {
        return all(method, pathPrefix).size();
    }

    /** method + 路径前缀匹配的全部请求。 */
    List<Recorded> all(String method, String pathPrefix) {
        synchronized (requests) {
            List<Recorded> out = new ArrayList<>();
            for (Recorded r : requests) {
                if (r.method().equals(method) && r.path().startsWith(pathPrefix)) {
                    out.add(r);
                }
            }
            return out;
        }
    }

    @Override
    public void close() {
        server.stop(0);
        executor.shutdownNow();
    }
}
