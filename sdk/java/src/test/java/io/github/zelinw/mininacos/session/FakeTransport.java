package io.github.zelinw.mininacos.session;

import com.fasterxml.jackson.databind.JsonNode;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.TransportClosedException;
import io.github.zelinw.mininacos.transport.Message;
import io.github.zelinw.mininacos.transport.Transport;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * 测试用假传输（session 包测试与其它包测试共用）：不建立真实连接。
 * send 仅记录进 {@link #sent} 供断言；入站帧由 {@link #injectPush} 直接注入队列；
 * 重连回调由 {@link #fireReconnect()} 手动触发；{@link #dial()} 默认空操作。
 */
public class FakeTransport implements Transport {

    /** 已发送的全部帧（按发送顺序，供断言）。 */
    public final List<Message> sent = new CopyOnWriteArrayList<>();

    /** 入站帧队列（Session 的分发线程直接从此消费）。 */
    public final BlockingQueue<Message> incoming = new LinkedBlockingQueue<>();

    /** 非 null 时 dial() 抛该异常（模拟首连失败）。 */
    public volatile RuntimeException dialError;

    /** 非 null 时 send() 抛该异常（模拟未连接的降级态；已关闭优先抛 TransportClosedException）。 */
    public volatile RuntimeException sendError;

    private final List<Runnable> reconnectCallbacks = new CopyOnWriteArrayList<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    @Override
    public void dial() {
        RuntimeException err = dialError;
        if (err != null) {
            throw err;
        }
    }

    @Override
    public void send(Message m) {
        if (closed.get()) {
            throw new TransportClosedException();
        }
        RuntimeException err = sendError;
        if (err != null) {
            throw err;
        }
        sent.add(m);
    }

    @Override
    public BlockingQueue<Message> incoming() {
        return incoming;
    }

    @Override
    public void onReconnect(Runnable callback) {
        reconnectCallbacks.add(callback);
    }

    @Override
    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        closed.set(true);
    }

    // ---- 测试辅助 ----

    /** 手动触发全部重连回调（模拟 transport 重连成功）。 */
    public void fireReconnect() {
        for (Runnable callback : reconnectCallbacks) {
            callback.run();
        }
    }

    /** 直接注入一条入站帧（data 为 JSON 字符串，如一次服务端 push）。 */
    public void injectPush(String type, long seq, String jsonData) {
        final JsonNode data;
        try {
            data = Json.MAPPER.readTree(jsonData);
        } catch (IOException e) {
            throw new IllegalArgumentException("测试帧 JSON 不合法: " + jsonData, e);
        }
        incoming.add(new Message(type, seq, data));
    }

    /** 过滤已发送帧中指定类型的帧（保持发送顺序）。 */
    public List<Message> sentFramesOfType(String type) {
        List<Message> out = new ArrayList<>();
        for (Message m : sent) {
            if (type.equals(m.type)) {
                out.add(m);
            }
        }
        return out;
    }
}
