package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.TransportClosedException;
import io.github.zelinw.mininacos.transport.Message;
import io.github.zelinw.mininacos.transport.Transport;

import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * 测试用假传输（包内 test helper）：记录发送的帧、可注入服务端推送帧，
 * 配合真实 Session 测订阅链路。
 */
final class RecordingTransport implements Transport {

    /** 已发送的帧（按发送顺序）。 */
    final List<Message> sent = new CopyOnWriteArrayList<>();

    private final BlockingQueue<Message> in = new LinkedBlockingQueue<>();
    private volatile boolean closed;

    @Override
    public void dial() {
        // no-op：测试不真正建连
    }

    @Override
    public void send(Message m) {
        if (closed) {
            throw new TransportClosedException();
        }
        sent.add(m);
    }

    @Override
    public BlockingQueue<Message> incoming() {
        return in;
    }

    @Override
    public void onReconnect(Runnable callback) {
        // no-op
    }

    @Override
    public boolean isClosed() {
        return closed;
    }

    @Override
    public void close() {
        closed = true;
    }

    /** 模拟服务端推送一帧（注入会话分发队列）。 */
    void push(Message m) {
        in.add(m);
    }
}
