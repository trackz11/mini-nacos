package io.github.zelinw.mininacos.transport;

import com.fasterxml.jackson.core.JsonProcessingException;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.MiniNacosException;
import io.github.zelinw.mininacos.TransportClosedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Transport 的 WebSocket 实现：JDK java.net.http.WebSocket（零第三方传输依赖）。
 * 语义规格完全对齐 Go SDK sdk/transport/ws.go（实现参照它逐段翻译）：
 *
 * <ul>
 *   <li>单条连接 ws(s)://&lt;addr&gt;/ws（?token= 鉴权），断线由内部指数退避重连接管
 *       （backoffMin 起 ×2 封顶 backoffMax，±jitter 抖动防惊群）；</li>
 *   <li>多地址：dial 依次尝试全部地址（每次失败 rotate），重连失败也 rotate，
 *       连接成功粘住当前地址；</li>
 *   <li>保活：pingInterval 周期 sendPing；读空闲 3×pingInterval 判死连接（触发重连）；
 *       收到服务端 ping 回 pong 并刷新空闲时钟；</li>
 *   <li>retryForever：首连全部失败后不放弃，转后台退避重试（容灾降级启动），
 *       dial 仍抛最后一次错误，成功后触发 onReconnect；</li>
 *   <li>incoming 队列容量 256、跨重连持久；写侧串行化（JDK 要求前一帧 future 完成才能发下一帧）；</li>
 *   <li>onReconnect 回调单个异常不中断其余；close 幂等，此后 send 抛 {@link TransportClosedException}。</li>
 * </ul>
 *
 * 线程：JDK Listener 线程只拼完整帧投队列；重连管理线程命名 mininacos-ws-&lt;n&gt;。
 */
public final class WebSocketTransport implements Transport {

    private static final Logger log = LoggerFactory.getLogger(WebSocketTransport.class);

    private static final int RECV_BUFFER = 256;

    private final WSConfig config;
    private final BlockingQueue<Message> incoming = new LinkedBlockingQueue<>(RECV_BUFFER);
    private final List<Runnable> onReconnectCallbacks = new ArrayList<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    /** 最近一次收到帧（数据/控制）的时间戳：读空闲判定，重连成功时重置。 */
    private final AtomicLong lastActivityMillis = new AtomicLong();
    /** 重连守护线程序号：线程命名 mininacos-ws-&lt;n&gt;。 */
    private final AtomicInteger threadSeq = new AtomicInteger();
    /** 数据帧写锁：JDK 要求前一帧 future 完成才能发下一帧，故 send 串行化。 */
    private final Object writeLock = new Object();

    /** 当前连接；volatile 保证调用方 / Listener / monitor 线程间可见。 */
    private volatile Conn currentConn;
    /** 惰性创建的 HTTP 客户端；sslContext 非空时绑定对应 SSLContext。 */
    private volatile HttpClient httpClient;
    /** 保活调度器；pingInterval &gt; 0 时随首条连接启动，close 时关闭。 */
    private volatile ScheduledExecutorService monitor;
    /** 当前重连守护线程；close 时中断以唤醒可中断 sleep。 */
    private volatile Thread reconnectThread;

    public WebSocketTransport(WSConfig config) {
        this.config = config;
    }

    @Override
    public void dial() {
        if (closed.get()) {
            throw new TransportClosedException();
        }
        if (currentConn != null) {
            throw new MiniNacosException("transport already dialed");
        }
        int attempts = config.servers != null ? config.servers.size() : 1;
        Exception last = null;
        for (int i = 0; i < attempts; i++) {
            String addr = config.servers != null ? config.servers.current() : config.addr;
            Conn conn;
            try {
                conn = dialOnce();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new MiniNacosException("dial interrupted", e);
            } catch (Exception e) {
                last = e;
                log.warn("dial ws://{} failed (attempt {}/{}): {}", addr, i + 1, attempts, e.toString());
                if (config.servers != null) {
                    config.servers.rotate(); // 本次失败，下次尝试切到下一个地址
                }
                continue;
            }
            if (closed.get()) { // 与 close 并发：丢弃新连接
                conn.abort();
                throw new TransportClosedException();
            }
            swapConn(conn);
            startReconnectThread(false);
            return;
        }
        if (config.retryForever && !closed.get()) {
            // 容灾降级启动：首连全部失败转后台退避重试（design-m8 §1.2），dial 仍抛最后一次错误
            startReconnectThread(true);
        }
        throw new MiniNacosException("dial failed after " + attempts + " attempt(s): " + last, last);
    }

    @Override
    public void send(Message m) {
        if (closed.get()) {
            throw new TransportClosedException();
        }
        Conn conn = currentConn;
        if (conn == null) {
            throw new MiniNacosException("transport not connected");
        }
        String json;
        try {
            json = Json.MAPPER.writeValueAsString(m);
        } catch (JsonProcessingException e) {
            throw new MiniNacosException("marshal message failed", e);
        }
        synchronized (writeLock) { // JDK 要求前一帧 future 完成才能发下一帧：写侧串行化
            try {
                conn.ws.sendText(json, true)
                        .get(config.requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new MiniNacosException("send interrupted", e);
            } catch (TimeoutException e) {
                throw new MiniNacosException("send timeout", e);
            } catch (ExecutionException e) {
                throw new MiniNacosException("send failed", e.getCause());
            }
        }
    }

    @Override
    public BlockingQueue<Message> incoming() {
        return incoming;
    }

    @Override
    public void onReconnect(Runnable callback) {
        synchronized (onReconnectCallbacks) {
            onReconnectCallbacks.add(callback);
        }
    }

    @Override
    public boolean isClosed() {
        return closed.get();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return; // CAS 幂等
        }
        Conn conn = currentConn;
        if (conn != null) {
            conn.abort(); // sendClose 后强杀
        }
        ScheduledExecutorService m = monitor;
        if (m != null) {
            m.shutdownNow();
        }
        Thread t = reconnectThread;
        if (t != null) {
            t.interrupt(); // closed 标志 + 可中断 sleep：唤醒重连线程退出
        }
    }

    // ---------- 内部实现 ----------

    /** 拨号地址：ws(s)://&lt;addr&gt;/ws；多地址取 Servers 当前地址，token 非空追加 ?token=。 */
    private URI dialURI() {
        String addr = config.servers != null ? config.servers.current() : config.addr;
        String scheme = config.sslContext != null ? "wss" : "ws";
        String uri = scheme + "://" + addr + "/ws";
        if (config.token != null && !config.token.isEmpty()) {
            uri = uri + "?token=" + URLEncoder.encode(config.token, StandardCharsets.UTF_8);
        }
        return URI.create(uri);
    }

    /** 单次拨号：sslContext 非空时 HttpClient 绑定对应 SSLContext（wss），握手超时取 requestTimeout。 */
    private Conn dialOnce() throws IOException, InterruptedException {
        Conn conn = new Conn();
        try {
            WebSocket ws = httpClient().newWebSocketBuilder()
                    .connectTimeout(config.requestTimeout)
                    .buildAsync(dialURI(), conn)
                    .get();
            conn.bind(ws);
            return conn;
        } catch (ExecutionException e) {
            // 握手超时由 connectTimeout 保证，超时表现为 IOException（WebSocketHandshakeException）
            Throwable cause = e.getCause();
            if (cause instanceof IOException io) {
                throw io;
            }
            throw new IOException("websocket handshake failed", cause);
        }
    }

    /** 惰性创建 HttpClient（OpenJDK 实现构造即起守护线程，未拨号就不占用）。 */
    private HttpClient httpClient() {
        HttpClient h = httpClient;
        if (h == null) {
            synchronized (this) {
                h = httpClient;
                if (h == null) {
                    HttpClient.Builder builder = HttpClient.newBuilder();
                    if (config.sslContext != null) {
                        builder.sslContext(config.sslContext);
                    }
                    h = builder.build();
                    httpClient = h;
                }
            }
        }
        return h;
    }

    /** 原子替换当前连接（旧连接 abort），刷新空闲时钟并按需启动保活。 */
    private void swapConn(Conn conn) {
        Conn old = currentConn;
        currentConn = conn;
        lastActivityMillis.set(System.currentTimeMillis());
        startMonitorIfNeeded();
        if (old != null) {
            old.abort();
        }
    }

    /** pingInterval &gt; 0 时启动单线程守护调度器（幂等；close 前 shutdownNow）。 */
    private void startMonitorIfNeeded() {
        if (config.pingInterval.isZero() || config.pingInterval.isNegative()) {
            return;
        }
        if (monitor != null || closed.get()) {
            return;
        }
        synchronized (this) {
            if (monitor != null || closed.get()) {
                return;
            }
            ScheduledExecutorService svc = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "mininacos-ws-monitor");
                t.setDaemon(true);
                return t;
            });
            long periodMillis = config.pingInterval.toMillis();
            svc.scheduleAtFixedRate(this::monitorTick, periodMillis, periodMillis, TimeUnit.MILLISECONDS);
            monitor = svc;
        }
    }

    /** 保活一次：读空闲超 3×pingInterval 判死关连接；否则 sendPing（写超时/失败也关连接触发重连）。 */
    private void monitorTick() {
        try {
            if (closed.get()) {
                return;
            }
            Conn conn = currentConn;
            if (conn == null) {
                return;
            }
            long idleTimeout = config.pingInterval.toMillis() * 3;
            long idle = System.currentTimeMillis() - lastActivityMillis.get();
            if (idle > idleTimeout) {
                log.warn("ws idle {}ms > {}ms, closing connection for reconnect", idle, idleTimeout);
                conn.abort();
                return;
            }
            WebSocket ws = conn.ws;
            if (ws == null) {
                return;
            }
            ws.sendPing(ByteBuffer.allocate(0))
                    .get(config.requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt(); // shutdownNow 中断：静默返回
        } catch (Exception e) {
            log.warn("ws ping failed, closing connection for reconnect", e);
            Conn conn = currentConn;
            if (conn != null) {
                conn.abort();
            }
        }
    }

    /** 起重连守护线程（命名 mininacos-ws-&lt;n&gt;）。initialRetry=true 表示首连失败兜底模式。 */
    private void startReconnectThread(boolean initialRetry) {
        Thread t = new Thread(null, () -> reconnectLoop(initialRetry),
                "mininacos-ws-" + threadSeq.incrementAndGet());
        t.setDaemon(true);
        reconnectThread = t;
        t.start();
    }

    /**
     * 重连主循环（对应 Go retryLoop + supervise）。
     * 首连兜底：按退避反复 dialOnce 直到成功，成功接管为常规守护并触发回调；
     * 常规守护：等当前连接死亡 → 退避重连，成功重置退避并触发回调，失败换地址。
     */
    private void reconnectLoop(boolean initialRetry) {
        Duration backoff = config.backoffMin;
        if (initialRetry) {
            while (!closed.get()) {
                if (!sleepJitter(backoff)) {
                    return; // close 期间退出
                }
                Conn conn = tryDial(backoff);
                if (conn == null) {
                    backoff = nextBackoff(backoff);
                    continue;
                }
                if (closed.get()) {
                    conn.abort();
                    return;
                }
                swapConn(conn);
                fireReconnect(); // 重试成功也触发回调（会话层据此重放订阅）
                break;
            }
        }
        while (!closed.get()) {
            Conn dead = awaitDeath();
            if (dead == null || closed.get()) {
                return;
            }
            log.debug("ws connection lost, start reconnecting");
            while (!closed.get()) {
                if (!sleepJitter(backoff)) {
                    return;
                }
                Conn conn = tryDial(backoff);
                if (conn == null) {
                    backoff = nextBackoff(backoff);
                    continue;
                }
                if (closed.get()) {
                    conn.abort();
                    return;
                }
                backoff = config.backoffMin; // 成功后重置退避
                swapConn(conn);
                fireReconnect();
                break;
            }
        }
    }

    /** 重连循环内的单次拨号：失败按 Go 语义换地址（多地址时 rotate），返回 null 表示失败。 */
    private Conn tryDial(Duration backoff) {
        String addr = config.servers != null ? config.servers.current() : config.addr;
        try {
            return dialOnce();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (Exception e) {
            log.debug("reconnect ws://{} failed, backoff={}", addr, backoff, e);
            // 多地址：换一个地址再退避重试；连接成功则粘住当前地址不轮换
            if (config.servers != null && config.servers.size() > 1) {
                config.servers.rotate();
            }
            return null;
        }
    }

    /** 等待当前连接死亡；closed 或中断返回 null。 */
    private Conn awaitDeath() {
        while (true) {
            if (closed.get()) {
                return null;
            }
            Conn conn = currentConn;
            if (conn == null) {
                // 理论不可达（进入本方法前必有连接）；防御性让路避免忙等
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return null;
                }
                continue;
            }
            try {
                if (conn.dead.await(100, TimeUnit.MILLISECONDS)) {
                    return conn;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
    }

    /** 等待 d（±jitter 抖动）；close 中断时返回 false。 */
    private boolean sleepJitter(Duration d) {
        try {
            Thread.sleep(jitterMillis(d));
            return !closed.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** 给退避加 ±jitter 抖动防重连惊群（公式照抄 Go ws.go：factor = 1 - j + 2*j*rand，j 越界钳制）。 */
    private long jitterMillis(Duration d) {
        double j = config.jitter;
        if (j <= 0) {
            return d.toMillis();
        }
        if (j > 1) {
            j = 1;
        }
        double factor = 1 - j + 2 * j * ThreadLocalRandom.current().nextDouble();
        return (long) (d.toMillis() * factor);
    }

    /** 指数退避 ×2，封顶 backoffMax。 */
    private Duration nextBackoff(Duration cur) {
        Duration next = cur.multipliedBy(2);
        return next.compareTo(config.backoffMax) > 0 ? config.backoffMax : next;
    }

    /** 依次执行全部重连回调；单个回调异常吞掉，其余继续（对应 Go recover）。 */
    private void fireReconnect() {
        Runnable[] callbacks;
        synchronized (onReconnectCallbacks) {
            callbacks = onReconnectCallbacks.toArray(new Runnable[0]);
        }
        for (Runnable cb : callbacks) {
            try {
                cb.run();
            } catch (Exception e) {
                log.warn("onReconnect callback threw (ignored)", e);
            }
        }
    }

    /**
     * 当前连接：JDK WebSocket + Listener 桥接 + 死亡信号（对应 Go 的 conn + connDead 通道）。
     * 每连接一个实例；onError/onClose 标记死亡唤醒重连线程，abort 供主动关连使用。
     */
    private final class Conn implements WebSocket.Listener {

        private final StringBuilder partial = new StringBuilder(); // 分片帧累积
        private final CountDownLatch dead = new CountDownLatch(1);
        private volatile WebSocket ws;
        private volatile boolean aborted;

        /** 绑定底层 WebSocket（onOpen 与 dialOnce 双方竞争，先到先得、幂等）。 */
        WebSocket bind(WebSocket socket) {
            synchronized (this) {
                if (ws == null) {
                    ws = socket;
                }
                return ws;
            }
        }

        /** 标记连接死亡（幂等）：唤醒重连线程（未 closed 时触发重连）。 */
        void markDead() {
            dead.countDown();
        }

        /** 主动关连接：sendClose 后强杀并标记死亡；并发幂等。 */
        void abort() {
            synchronized (this) {
                if (aborted) {
                    return;
                }
                aborted = true;
            }
            WebSocket c = ws;
            if (c != null) {
                try {
                    c.sendClose(WebSocket.NORMAL_CLOSURE, "")
                            .get(config.requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (Exception ignored) {
                    // 连接已坏或已关：忽略
                }
                c.abort();
            }
            markDead();
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            bind(webSocket);
            lastActivityMillis.set(System.currentTimeMillis());
            WebSocket.Listener.super.onOpen(webSocket); // 默认 request(1)
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            lastActivityMillis.set(System.currentTimeMillis());
            partial.append(data);
            if (last) { // 拼完整帧才解析投递
                String frame = partial.toString();
                partial.setLength(0);
                dispatch(frame);
            }
            return WebSocket.Listener.super.onText(webSocket, data, last); // 默认 request(1)
        }

        @Override
        public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
            // JDK 默认实现已自动回 pong，这里只需刷新空闲时钟
            lastActivityMillis.set(System.currentTimeMillis());
            return WebSocket.Listener.super.onPing(webSocket, message);
        }

        @Override
        public CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
            lastActivityMillis.set(System.currentTimeMillis());
            return WebSocket.Listener.super.onPong(webSocket, message);
        }

        @Override
        public CompletableFuture<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            log.debug("ws closed: {} {}", statusCode, reason);
            markDead(); // 触发重连（若未 closed）
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            log.debug("ws error", error);
            markDead();
        }

        /** 反序列化入站帧投递 incoming；坏帧丢弃连接保持；慢消费者关连接触发重连。 */
        private void dispatch(String frame) {
            Message m;
            try {
                m = Json.MAPPER.readValue(frame, Message.class);
            } catch (JsonProcessingException e) {
                log.debug("bad frame dropped: {}", frame, e); // 坏帧丢弃，连接保持
                return;
            }
            try {
                if (closed.get()) {
                    return; // close 后不再投递（队列可留残帧）
                }
                if (!incoming.offer(m, config.requestTimeout.toMillis(), TimeUnit.MILLISECONDS)) {
                    // 消费太慢：关连接触发重连重放（等价 Go 慢消费者被服务端断开兜底）
                    log.warn("incoming queue full (slow consumer), closing connection for reconnect");
                    abort();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                abort();
            }
        }
    }
}
