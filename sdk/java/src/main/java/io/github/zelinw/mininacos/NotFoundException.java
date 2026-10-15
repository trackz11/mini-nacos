package io.github.zelinw.mininacos;

/**
 * 服务端返回 404：实例或配置不存在（对应 Go SDK 的 ErrNotFound）。
 * 心跳循环据此判定“服务端已丢实例”并自动重注册。
 */
public class NotFoundException extends MiniNacosException {

    /** 请求方法与路径，仅用于排障信息。 */
    public final String method;
    public final String path;

    public NotFoundException(String method, String path) {
        super("not found: " + method + " " + path);
        this.method = method;
        this.path = path;
    }
}
