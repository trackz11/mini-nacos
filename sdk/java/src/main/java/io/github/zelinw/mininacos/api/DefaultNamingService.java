package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.NotFoundException;
import io.github.zelinw.mininacos.session.Instance;
import io.github.zelinw.mininacos.session.Session;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * NamingService 默认实现：注册/注销/心跳/订阅。
 * 语义规格完全对齐 Go SDK sdk/mininacos/naming.go：
 *
 * <ul>
 *   <li>register：POST /v1/ns/instance（namespace/serviceName/ip/port/weight/metadata）
 *       成功后在共享 scheduler 上启动周期心跳；同实例重复注册先停旧心跳；</li>
 *   <li>心跳：周期 PUT /v1/ns/beat；收到 404（{@link NotFoundException}）自动重新
 *       POST 注册并继续心跳（§7.5 语义）；心跳失败（网络错）不重注册、等下个周期；</li>
 *   <li>deregister：DELETE /v1/ns/instance（带 JSON body）并停对应心跳；</li>
 *   <li>subscribe：session.subscribeService，推送先整体替换 Picker 再触发 onChanged；</li>
 *   <li>close 编排入口：stopAllHeartbeats → deregisterAll（尽力而为，预算内）。</li>
 * </ul>
 */
public final class DefaultNamingService implements NamingService {

    private static final Logger LOG = LoggerFactory.getLogger(DefaultNamingService.class);

    private final ClientConfig config;
    private final HttpApi http;
    private final Session session;
    private final ScheduledExecutorService scheduler;
    private final Map<HeartbeatKey, ScheduledFuture<?>> beats = new ConcurrentHashMap<>();

    public DefaultNamingService(ClientConfig config, HttpApi http, Session session,
                                ScheduledExecutorService scheduler) {
        this.config = config;
        this.http = http;
        this.session = session;
        this.scheduler = scheduler;
    }

    /** 注册/心跳/注销请求体，与服务端 instanceRequest 同形（§7）。 */
    private record InstancePayload(
            String namespace,
            String serviceName,
            String ip,
            int port,
            double weight,
            Map<String, String> metadata) {
    }

    /** 唯一确定一个已注册实例及其心跳循环（Go beatKey）。 */
    private record HeartbeatKey(String namespace, String serviceName, String ip, int port) {
    }

    @Override
    public void register(String serviceName, String ip, int port) {
        register(serviceName, ip, port, RegisterOptions.defaults());
    }

    @Override
    public void register(String serviceName, String ip, int port, RegisterOptions options) {
        InstancePayload payload = new InstancePayload(config.namespace(), serviceName, ip, port,
                options.weight, options.metadata);
        HeartbeatKey key = new HeartbeatKey(payload.namespace(), payload.serviceName(),
                payload.ip(), payload.port());
        stopBeat(key); // 同实例重复注册先停旧心跳
        http.post("/v1/ns/instance", payload);
        startBeat(key, payload);
    }

    @Override
    public void deregister(String serviceName, String ip, int port) {
        HeartbeatKey key = new HeartbeatKey(config.namespace(), serviceName, ip, port);
        stopBeat(key);
        http.delete("/v1/ns/instance",
                new InstancePayload(key.namespace(), key.serviceName(), key.ip(), key.port(), 0, null));
    }

    @Override
    public Picker subscribe(String serviceName, Consumer<List<Instance>> onChanged) {
        Picker picker = new Picker(config.pickerStrategy());
        session.subscribeService(config.namespace(), serviceName, insts -> {
            picker.replace(insts);
            if (onChanged != null) {
                onChanged.accept(insts);
            }
        });
        return picker;
    }

    /**
     * 停全部心跳（MiniNacosClient.close 第一步调用）。只取消任务、保留 beats 表项，
     * 供随后的 deregisterAll 快照注销清单——Go 版先清表再注销导致 Close 实际不
     * 注销任何实例，此处修正（design-m9 §11）。
     */
    public void stopAllHeartbeats() {
        for (ScheduledFuture<?> future : beats.values()) {
            future.cancel(false);
        }
    }

    /** 尽力注销全部已注册实例（不做错误处理，超预算放弃）；close 第二步调用。 */
    public void deregisterAll(Duration budget) {
        // 快照并清空 key 列表（心跳任务已由 stopAllHeartbeats 全部取消）
        List<HeartbeatKey> keys = List.copyOf(beats.keySet());
        beats.clear();
        long deadline = System.nanoTime() + budget.toNanos();
        for (HeartbeatKey key : keys) {
            if (System.nanoTime() >= deadline) {
                break; // 超预算放弃剩余
            }
            try {
                http.delete("/v1/ns/instance", new InstancePayload(
                        key.namespace(), key.serviceName(), key.ip(), key.port(), 0, null));
            } catch (RuntimeException e) {
                LOG.debug("deregisterAll {} failed: {}", key, e.getMessage());
            }
        }
    }

    /** 启动周期心跳（首个周期后触发，Go startBeat 的 ticker 语义）。 */
    private void startBeat(HeartbeatKey key, InstancePayload payload) {
        long intervalMs = config.heartbeatInterval().toMillis();
        ScheduledFuture<?> future = scheduler.scheduleAtFixedRate(
                () -> beatOnce(key, payload), intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        beats.put(key, future);
    }

    /**
     * 单次心跳：PUT /v1/ns/beat；404 说明服务端实例已丢（重启/淘汰），
     * 自动重新 POST 注册并继续心跳；其余失败吞掉等下个周期。
     */
    private void beatOnce(HeartbeatKey key, InstancePayload payload) {
        try {
            http.put("/v1/ns/beat", payload);
        } catch (NotFoundException e) {
            try {
                http.post("/v1/ns/instance", payload);
            } catch (RuntimeException re) {
                LOG.debug("re-register {} failed: {}", key, re.getMessage());
            }
        } catch (RuntimeException e) {
            LOG.debug("heartbeat {} failed: {}", key, e.getMessage());
        }
    }

    /** 停止并摘除指定实例的心跳；不存在则为空操作（Go stopBeat）。 */
    private void stopBeat(HeartbeatKey key) {
        ScheduledFuture<?> future = beats.remove(key);
        if (future != null) {
            future.cancel(false);
        }
    }
}
