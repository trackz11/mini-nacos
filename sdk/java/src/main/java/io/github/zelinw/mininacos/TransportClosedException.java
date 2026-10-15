package io.github.zelinw.mininacos;

/** 传输已关闭后仍调用 dial/send（对应 Go SDK 的 transport.ErrClosed）。 */
public class TransportClosedException extends MiniNacosException {

    public TransportClosedException() {
        super("transport closed");
    }
}
