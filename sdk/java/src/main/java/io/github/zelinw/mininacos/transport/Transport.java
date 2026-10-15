package io.github.zelinw.mininacos.transport;

import java.util.concurrent.BlockingQueue;

/**
 * SDK 的唯一传输抽象（对应 Go SDK transport.Transport，design-m2 §8.1）。
 * 连接与重连是传输层的事，订阅重放归会话层；gRPC 实现二期在此接口下加入。
 *
 * <p>实现约定：
 * <ul>
 *   <li>{@link #dial()} 首连失败即抛 {@code MiniNacosException}（retryForever 开启时
 *       记录失败并转后台退避重试，降级语义见 design-m9 §5.2）；</li>
 *   <li>{@link #incoming()} 返回的队列跨重连持久，服务端推送与应答共用；</li>
 *   <li>重连成功后依次执行全部 {@link #onReconnect} 回调，单个回调异常不中断其余；</li>
 *   <li>{@link #close()} 幂等，此后 send 抛 {@code TransportClosedException}。</li>
 * </ul>
 */
public interface Transport extends AutoCloseable {

    /** 建立首条连接；多地址模式依次尝试全部地址，全部失败抛最后异常。 */
    void dial();

    /** 发送一帧；未连接或已关闭抛异常，会话层靠重连重放兜底。 */
    void send(Message m);

    /** 入站帧队列（容量实现自定，跨重连持久）。 */
    BlockingQueue<Message> incoming();

    /** 注册重连成功回调；会话层在此重放订阅。 */
    void onReconnect(Runnable callback);

    boolean isClosed();

    @Override
    void close();
}
