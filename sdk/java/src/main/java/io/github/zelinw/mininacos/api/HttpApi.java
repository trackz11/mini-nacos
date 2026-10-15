package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.HttpStatusException;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.MiniNacosException;
import io.github.zelinw.mininacos.NotFoundException;
import io.github.zelinw.mininacos.transport.Servers;

import javax.net.ssl.SSLContext;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;

/**
 * 统一 REST 访问（包内可见）：编码请求体、按地址轮换容错重试、检查状态码。
 * 语义规格完全对齐 Go SDK sdk/mininacos/http.go：
 *
 * <ul>
 *   <li>仅网络层错误（IOException，含超时）或 503（no leader）换下一地址重试一次
 *       （多地址时）；404 等业务错误绝不重试；</li>
 *   <li>404 → NotFoundException；其他非 2xx → HttpStatusException；</li>
 *   <li>token 非空时加 Authorization: Bearer；sslContext 非空时基址切 https；</li>
 *   <li>响应体读取上限 1MB；JSON 编解码走 {@link Json#MAPPER}。</li>
 * </ul>
 */
final class HttpApi {

    /** 响应体读取上限，防异常服务端撑爆内存（Go respBodyLimit）。 */
    private static final int RESP_BODY_LIMIT = 1 << 20;

    private final Servers servers;
    private final String token;
    private final SSLContext sslContext;
    private final Duration requestTimeout;
    private final HttpClient client;

    HttpApi(Servers servers, String token, SSLContext sslContext, Duration requestTimeout) {
        this.servers = servers;
        this.token = token;
        this.sslContext = sslContext;
        this.requestTimeout = requestTimeout;
        HttpClient.Builder builder = HttpClient.newBuilder().connectTimeout(requestTimeout);
        if (sslContext != null) {
            builder.sslContext(sslContext);
        }
        this.client = builder.build();
    }

    /** GET 并把响应解码为 type；path 含查询串。 */
    <T> T get(String path, Class<T> type) {
        byte[] data = doWithRetry("GET", path, null);
        if (data.length == 0) {
            return null; // 与 Go 一致：空响应体不解码
        }
        try {
            return Json.MAPPER.readValue(data, type);
        } catch (IOException e) {
            // 解码失败不重试（与 Go 一致：非 url.Error/statusError 不 failover）
            throw new MiniNacosException("decode GET " + path + ": " + e.getMessage(), e);
        }
    }

    /** POST JSON 请求体。 */
    void post(String path, Object body) {
        doWithRetry("POST", path, encode(path, body));
    }

    /** PUT JSON 请求体。 */
    void put(String path, Object body) {
        doWithRetry("PUT", path, encode(path, body));
    }

    /** DELETE（带 JSON 请求体，与服务端注销语义一致）。 */
    void delete(String path, Object body) {
        doWithRetry("DELETE", path, encode(path, body));
    }

    /** 统一重试循环：仅"值得换地址"的错误且还有次数时 rotate 重试（Go do）。 */
    private byte[] doWithRetry(String method, String path, byte[] payload) {
        int attempts = servers.size() > 1 ? 2 : 1;
        for (int i = 0; ; i++) {
            MiniNacosException err = null;
            byte[] data = null;
            try {
                data = doOnce(method, path, payload);
            } catch (MiniNacosException e) {
                err = e;
            }
            if (err == null) {
                return data;
            }
            if (i + 1 >= attempts || !failoverable(err)) {
                throw err;
            }
            servers.rotate(); // 换下一个地址重试
        }
    }

    /** 向当前地址发一次请求（Go doOnce）。 */
    private byte[] doOnce(String method, String path, byte[] payload) {
        HttpRequest.Builder req = HttpRequest.newBuilder(
                URI.create(scheme() + "://" + servers.current() + path));
        if (payload != null) {
            req.header("Content-Type", "application/json");
        }
        if (token != null && !token.isEmpty()) {
            req.header("Authorization", "Bearer " + token);
        }
        req.timeout(requestTimeout);
        // body 每次尝试用同一字节数组重建 publisher（Go：body 不可重复读，重建 reader）
        req.method(method, payload != null
                ? HttpRequest.BodyPublishers.ofByteArray(payload)
                : HttpRequest.BodyPublishers.noBody());
        HttpResponse<byte[]> resp;
        try {
            resp = client.send(req.build(), HttpResponse.BodyHandlers.ofByteArray());
        } catch (IOException e) {
            // 网络层错误（含 HttpTimeoutException）：唯一可换地址重试的一类
            throw new MiniNacosException(method + " " + servers.current() + path + ": " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new MiniNacosException(method + " " + path + " interrupted", e);
        }
        int status = resp.statusCode();
        byte[] data = resp.body() == null ? new byte[0]
                : (resp.body().length > RESP_BODY_LIMIT
                        ? Arrays.copyOf(resp.body(), RESP_BODY_LIMIT)
                        : resp.body());
        if (status == 404) {
            throw new NotFoundException(method, path);
        }
        if (status < 200 || status > 299) {
            throw new HttpStatusException(status, method, path, new String(data, StandardCharsets.UTF_8));
        }
        return data;
    }

    /** HTTP 基址协议；sslContext 非空时为 https。 */
    private String scheme() {
        return sslContext != null ? "https" : "http";
    }

    /** 请求体编码；失败不可重试（Go 在进入重试循环前返回错误）。 */
    private static byte[] encode(String path, Object body) {
        try {
            return Json.MAPPER.writeValueAsBytes(body);
        } catch (IOException e) {
            throw new MiniNacosException("encode " + path + ": " + e.getMessage(), e);
        }
    }

    /**
     * 该错误是否值得换下一地址重试：网络层错误（这里已包装为普通
     * {@link MiniNacosException}）或 503（no leader）；404 等业务错误绝不重试（Go failoverable）。
     */
    private static boolean failoverable(MiniNacosException e) {
        if (e instanceof NotFoundException) {
            return false;
        }
        if (e instanceof HttpStatusException hse) {
            return hse.isFailoverable();
        }
        return true; // 网络层错误（IOException/HttpTimeoutException 包装而来）
    }
}
