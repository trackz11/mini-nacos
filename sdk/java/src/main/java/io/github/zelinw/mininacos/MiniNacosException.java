package io.github.zelinw.mininacos;

/**
 * mini-nacos SDK 异常基类：全部为 unchecked，避免在回调与 lambda 中强制捕获。
 * 与 Go SDK 的 error 返回值一一对应（design-m9 §11）。
 */
public class MiniNacosException extends RuntimeException {

    public MiniNacosException(String message) {
        super(message);
    }

    public MiniNacosException(String message, Throwable cause) {
        super(message, cause);
    }
}
