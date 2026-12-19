package io.github.zelinw.mininacos;

import io.github.zelinw.mininacos.api.ConfigService;
import io.github.zelinw.mininacos.api.DefaultConfigService;
import io.github.zelinw.mininacos.api.DefaultNamingService;
import io.github.zelinw.mininacos.api.HttpApiFactory;
import io.github.zelinw.mininacos.api.NamingService;
import io.github.zelinw.mininacos.session.FileCacheStore;
import io.github.zelinw.mininacos.session.Session;
import io.github.zelinw.mininacos.transport.Servers;
import io.github.zelinw.mininacos.transport.WebSocketTransport;
import io.github.zelinw.mininacos.transport.WSConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * mini-nacos Java 客户端门面（对应 Go SDK mininacos.NewClient/Client）。
 *
 * <p>装配：ClientConfig → Servers（HTTP 与 WS 共用）→ WebSocketTransport →
 * Session（先于 dial 构造，保证重放不错过首次重连）→ Config/Naming 服务 +
 * 共享 scheduler（心跳/防抖）。close 顺序：停心跳 → 尽力注销全部（500ms 预算）→
 * 关会话 → 关传输 → flush 快照；幂等。
 *
 * <p>开启 failoverCacheDir 时 dial 失败不抛异常：返回降级态客户端
 * （transport 后台退避重连，订阅以快照最后已知值兜底，design-m8 §1.2）。
 */
public final class MiniNacosClient implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MiniNacosClient.class);

    /** close 时注销全部已注册实例的总时限（对应 Go SDK closeDeadline）。 */
    private static final Duration CLOSE_DEREGISTER_BUDGET = Duration.ofMillis(500);

    private final DefaultConfigService configService;
    private final DefaultNamingService namingService;
    private final Session session;
    private final WebSocketTransport transport;
    private final ScheduledExecutorService scheduler;
    /** 容灾快照存取；null = 未开启（design-m8 §1）。 */
    private final FileCacheStore cache;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    MiniNacosClient(ClientConfig config) {
        Objects.requireNonNull(config, "config");
        // 1. HTTP 与 WS 共用的多地址轮换器（Go client.go: transport.NewServers(addr, backups...)）
        Servers servers = new Servers(config.serverAddr(), config.backupServers().toArray(new String[0]));
        // 2. WS 参数：开启容灾时 retryForever（降级启动后由后台退避重连）
        WSConfig wsConfig = new WSConfig(config.serverAddr(), servers, config.token(),
                config.backoffMin(), config.backoffMax(), config.pingInterval(),
                0.2, config.sslContext(), config.failoverCacheDir() != null, config.requestTimeout());
        WebSocketTransport tp = new WebSocketTransport(wsConfig);
        // 3. 会话先于 dial 构造，保证 onReconnect 不错过首次重连（对齐 Go client.go）
        FileCacheStore cacheStore = config.failoverCacheDir() != null
                ? new FileCacheStore(config.failoverCacheDir()) : null;
        ConfigChangeLog changeLog = new ConfigChangeLog();
        Session sess = new Session(tp, cacheStore, ev -> changeLog.record(
                "push", ev.namespace, ev.group, ev.dataId, ev.content, ev.digest));
        try {
            tp.dial();
        } catch (MiniNacosException e) {
            if (cacheStore == null) {
                // 失败即失败：回收已启动的会话线程与传输，不泄漏资源（Go: cancel() 后返回错误）
                closeQuietly(sess, "session");
                closeQuietly(tp, "transport");
                throw new MiniNacosException("dial ws " + config.serverAddr() + ": " + e.getMessage(), e);
            }
            // 降级启动：订阅先用快照最后已知值兜底，首连由后台退避重试，
            // 成功后 onReconnect 重放订阅、digest 差异补推自动追平（design-m8 §1.2）
            log.warn("dial ws {} failed, start degraded with failover cache: {}",
                    config.serverAddr(), e.getMessage());
        }
        // 4. 共享 scheduler（注册心跳/推送防抖，随 close 停止）与 REST 门面
        ScheduledExecutorService schedulerPool = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "mininacos-scheduler");
            t.setDaemon(true);
            return t;
        });
        var http = HttpApiFactory.create(servers, config.token(), config.sslContext(), config.requestTimeout());
        this.namingService = new DefaultNamingService(config, http, sess, schedulerPool);
        this.configService = new DefaultConfigService(config, http, sess, changeLog);
        this.session = sess;
        this.transport = tp;
        this.scheduler = schedulerPool;
        this.cache = cacheStore;
    }

    /**
     * 连接并返回客户端；dial 失败时：未开容灾抛 MiniNacosException，
     * 已开容灾记日志返回降级态客户端。
     */
    public static MiniNacosClient create(ClientConfig config) {
        return new MiniNacosClient(config);
    }

    /** 配置中心 API。 */
    public ConfigService config() {
        return configService;
    }

    /** 服务发现 API。 */
    public NamingService naming() {
        return namingService;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return; // 幂等
        }
        try {
            namingService.stopAllHeartbeats();
        } catch (Exception e) {
            log.warn("stop heartbeats failed on close: {}", e.getMessage());
        }
        try {
            // 尽力注销全部已注册实例，注销失败不阻塞关闭（对齐 Go client.go）
            namingService.deregisterAll(CLOSE_DEREGISTER_BUDGET);
        } catch (Exception e) {
            log.warn("deregister all failed on close: {}", e.getMessage());
        }
        closeQuietly(session, "session");
        closeQuietly(transport, "transport");
        scheduler.shutdownNow();
        if (cache != null) {
            // flush 防抖窗口内未写的最后变更
            try {
                cache.close();
            } catch (Exception e) {
                log.warn("close failover cache failed: {}", e.getMessage());
            }
        }
    }

    /** 逐项关闭并吞掉异常（close 链路尽力而为，单项失败不阻塞其余步骤）。 */
    private static void closeQuietly(AutoCloseable resource, String what) {
        try {
            resource.close();
        } catch (Exception e) {
            log.warn("close {} failed: {}", what, e.getMessage());
        }
    }
}
