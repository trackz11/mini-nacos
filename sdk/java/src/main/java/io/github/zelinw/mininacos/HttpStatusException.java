package io.github.zelinw.mininacos;

/**
 * 非 2xx 且非 404 的 HTTP 响应（对应 Go SDK 的 statusError）。
 * 503（no leader）会触发 SDK 内部换地址重试，其余原样抛出。
 */
public class HttpStatusException extends MiniNacosException {

    public final int status;
    public final String method;
    public final String path;
    public final String body;

    public HttpStatusException(int status, String method, String path, String body) {
        super("http " + status + " " + method + " " + path + ": " + body);
        this.status = status;
        this.method = method;
        this.path = path;
        this.body = body;
    }

    /** 是否为可换地址重试的 503（服务端无 leader）。 */
    public boolean isFailoverable() {
        return status == 503;
    }
}
