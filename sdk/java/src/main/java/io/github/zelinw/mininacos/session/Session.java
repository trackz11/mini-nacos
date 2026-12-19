package io.github.zelinw.mininacos.session;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.zelinw.mininacos.Json;
import io.github.zelinw.mininacos.MiniNacosException;
import io.github.zelinw.mininacos.TransportClosedException;
import io.github.zelinw.mininacos.transport.Message;
import io.github.zelinw.mininacos.transport.Transport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * 传输之上的会话层：维护订阅表，消费推送帧，分发回调，重连后重放订阅。
 * 语义规格完全对齐 Go SDK sdk/session/session.go + failover.go（实现参照它逐段翻译）：
 *
 * <ul>
 *   <li>订阅簿记：config 按 (ns, group, dataId)、service 按 (ns, serviceName)；
 *       重复订阅替换回调并重放订阅帧；</li>
 *   <li>digest 幂等去重：push 到达时与本地指纹比对，相同不触发回调；</li>
 *   <li>每条 config.push 回 ack 帧 {"seq":&lt;push 的 seq&gt;}；service.push 不回 ack；</li>
 *   <li>onReconnect → 重放全部订阅：config 带当前本地 digest（服务端差异补推），
 *       service 重发订阅帧；</li>
 *   <li>容灾（cache 非 null）：构造时 load 快照播种（配置留内存等订阅触发 FromCache
 *       回调，服务实例直接进 serviceCache）；订阅命中快照先立即回调再发订阅帧；
 *       每次推送更新内存缓存并 save 快照（实现自带防抖）；发送订阅帧失败时除
 *       传输已关闭外不视为失败（重连重放兜底）；</li>
 *   <li>group 空串取 {@link #DEFAULT_GROUP}；回调在会话分发线程上执行（锁外语义：
 *       持锁期间只做簿记，回调不得在锁内调用）。</li>
 * </ul>
 *
 * 线程：内部分发线程命名 mininacos-session，循环消费 {@link Transport#incoming()}。
 */
public final class Session implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(Session.class);

    /** 分发线程的入站帧轮询间隔：close 只置位 + 中断，靠短轮询及时察觉退出。 */
    private static final long POLL_MILLIS = 200;

    public static final String DEFAULT_GROUP = "DEFAULT_GROUP";

    // 帧类型常量（design-m2 §6.1 帧协议表），实现内部使用。
    static final String FRAME_CONFIG_SUBSCRIBE = "config.subscribe";
    static final String FRAME_CONFIG_UNSUBSCRIBE = "config.unsubscribe";
    static final String FRAME_CONFIG_PUSH = "config.push";
    static final String FRAME_SERVICE_SUBSCRIBE = "service.subscribe";
    static final String FRAME_SERVICE_UNSUBSCRIBE = "service.unsubscribe";
    static final String FRAME_SERVICE_PUSH = "service.push";
    static final String FRAME_ACK = "ack";

    private final Transport tp;
    /** 容灾快照存取；null = 未开启内容缓存（design-m8 §1.3）。 */
    private final CacheStore cache;
    /** 配置推送钩子：digest 变化被接受时在回调外调用（SDK 上层用于对比日志）；可为 null。 */
    private final Consumer<ContentEvent> configPushHook;

    /** 全部订阅簿记与缓存由一把锁保护；回调一律在锁外执行。 */
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<ConfigKey, ConfigSub> configSubs = new HashMap<>();
    private final Map<ServiceKey, Consumer<List<Instance>>> serviceSubs = new HashMap<>();
    /** 最近一次推送的实例快照（整体替换；常态维护，但仅容灾开启时才落盘/播种回调）。 */
    private final Map<ServiceKey, List<Instance>> serviceCache = new HashMap<>();
    /** 容灾内容缓存：播种值 + 最近推送内容（仅 cache != null 时维护）。 */
    private final Map<ConfigKey, CachedConfig> contentCache = new HashMap<>();

    /** 帧序号，从 1 起自增（AtomicLong 自身原子，分配处与 Go 一致在簿记锁内）。 */
    private final AtomicLong seq = new AtomicLong(1);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private volatile Thread dispatchThread;

    /**
     * 构造会话并启动分发线程；重连成功时自动重放全部订阅。
     * 须在 transport.dial() 之前构造（保证 onReconnect 不错过首次重连）。
     */
    public Session(Transport transport) {
        this(transport, null, null);
    }

    /** 同上，开启容灾快照（cache 非 null 时播种 + 落盘，见类注释）。 */
    public Session(Transport transport, CacheStore cache) {
        this(transport, cache, null);
    }

    /** 同上，另可注册配置推送钩子（仅 digest 变化被接受时在回调外调用）。 */
    public Session(Transport transport, CacheStore cache, Consumer<ContentEvent> configPushHook) {
        this.tp = transport;
        this.cache = cache;
        this.configPushHook = configPushHook;
        if (cache != null) {
            cache.load().ifPresent(this::seedSnapshot); // 播种；损坏/缺失由实现记日志返回 empty
        }
        transport.onReconnect(this::replayAll);
        Thread dispatcher = new Thread(this::run, "mininacos-session");
        dispatcher.setDaemon(true);
        this.dispatchThread = dispatcher;
        dispatcher.start();
    }

    /**
     * 登记配置订阅并发送 config.subscribe；localDigest 为本地已知指纹（空串 = 无）。
     * 容灾播种命中且调用方无本地已知值时：先以快照 digest 作为本地已知值并立即触发
     * 一次 FromCache 回调，再照常发送订阅帧（服务端差异补推，值相同无重复回调）。
     */
    public void subscribeConfig(String namespace, String group, String dataId,
                                String localDigest, Consumer<ContentEvent> cb) {
        if (group == null || group.isEmpty()) {
            group = DEFAULT_GROUP;
        }
        if (localDigest == null) {
            localDigest = "";
        }
        ConfigKey key = new ConfigKey(namespace, group, dataId);
        ContentEvent cached = null;
        long frameSeq;
        lock.lock();
        try {
            if (cache != null && localDigest.isEmpty()) {
                CachedConfig hit = contentCache.get(key);
                if (hit != null) { // 播种命中：以快照 digest 作为本地已知值，准备 FromCache 回调
                    localDigest = hit.digest;
                    cached = new ContentEvent(namespace, group, dataId, hit.content, hit.digest, true);
                }
            }
            configSubs.put(key, new ConfigSub(localDigest, cb)); // 重复订阅：替换回调并重放订阅帧
            frameSeq = seq.getAndIncrement();
        } finally {
            lock.unlock();
        }

        if (cached != null && cb != null) {
            cb.accept(cached); // 回调在锁外、发送订阅帧前执行
        }
        sendSubscribe(new Message(FRAME_CONFIG_SUBSCRIBE, frameSeq,
                configSubscribeData(namespace, group, dataId, localDigest)));
    }

    /** 退订配置（同步移除容灾内容缓存）。 */
    public void unsubscribeConfig(String namespace, String group, String dataId) {
        if (group == null || group.isEmpty()) {
            group = DEFAULT_GROUP;
        }
        ConfigKey key = new ConfigKey(namespace, group, dataId);
        long frameSeq;
        lock.lock();
        try {
            configSubs.remove(key);
            contentCache.remove(key); // 同步移除容灾内容缓存
            frameSeq = seq.getAndIncrement();
        } finally {
            lock.unlock();
        }
        try {
            tp.send(new Message(FRAME_CONFIG_UNSUBSCRIBE, frameSeq,
                    configSubscribeData(namespace, group, dataId, null)));
        } catch (TransportClosedException e) {
            throw e; // 客户端已关闭：照抛
        } catch (MiniNacosException e) {
            if (cache == null) {
                throw e;
            }
            // 容灾开启：退订帧发送失败不视为失败（订阅表已移除）
        }
    }

    /** 登记服务订阅并发送 service.subscribe；容灾播种命中时先以快照触发一次回调。 */
    public void subscribeService(String namespace, String serviceName,
                                 Consumer<List<Instance>> cb) {
        ServiceKey key = new ServiceKey(namespace, serviceName);
        List<Instance> cached = null;
        long frameSeq;
        lock.lock();
        try {
            if (cache != null) { // serviceCache 常态也在维护，播种回调仅在容灾开启时触发
                cached = serviceCache.get(key);
            }
            serviceSubs.put(key, cb); // 重复订阅：替换回调并重放订阅帧
            frameSeq = seq.getAndIncrement();
        } finally {
            lock.unlock();
        }

        if (cached != null && cb != null) {
            cb.accept(new ArrayList<>(cached)); // 拷贝，避免回调方改写内部缓存；锁外执行
        }
        sendSubscribe(new Message(FRAME_SERVICE_SUBSCRIBE, frameSeq,
                serviceSubscribeData(namespace, serviceName)));
    }

    /** 退订服务。 */
    public void unsubscribeService(String namespace, String serviceName) {
        ServiceKey key = new ServiceKey(namespace, serviceName);
        long frameSeq;
        lock.lock();
        try {
            serviceSubs.remove(key);
            serviceCache.remove(key);
            frameSeq = seq.getAndIncrement();
        } finally {
            lock.unlock();
        }
        tp.send(new Message(FRAME_SERVICE_UNSUBSCRIBE, frameSeq,
                serviceSubscribeData(namespace, serviceName)));
    }

    /** 幂等关闭：停分发线程；不关闭 transport（归属门面管理）。 */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            Thread dispatcher = dispatchThread;
            if (dispatcher != null) {
                dispatcher.interrupt(); // 唤醒 poll 等待，尽快退出
            }
        }
    }

    // ---- 内部实现 ----

    /** 消费入站帧直到 close 置位。 */
    private void run() {
        BlockingQueue<Message> incoming = tp.incoming();
        while (!closed.get()) {
            Message m;
            try {
                m = incoming.poll(POLL_MILLIS, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) {
                break; // close() 中断唤醒：退出循环
            }
            if (m == null) {
                continue;
            }
            try {
                dispatch(m);
            } catch (RuntimeException e) {
                // 单帧处理/回调异常不终止分发线程（否则会话静默失效，push 从此无人消费）
                log.warn("mininacos: session dispatch {} failed: {}", m.type, e.toString());
            }
        }
    }

    /** 按 type 分发；subscribe.ok/error/ack 本期仅忽略（§6.1）。 */
    private void dispatch(Message m) {
        String type = m.type == null ? "" : m.type;
        switch (type) {
            case FRAME_CONFIG_PUSH -> onConfigPush(m);
            case FRAME_SERVICE_PUSH -> onServicePush(m);
            default -> { }
        }
    }

    /** 处理配置推送：digest 与本地相同则不触发回调（幂等去重），并对每条 push 回 ack。 */
    private void onConfigPush(Message m) {
        if (m.data == null || !m.data.isObject()) {
            return; // 负载缺失/不合法：照 Go Unmarshal 失败直接丢弃
        }
        String namespace = m.data.path("namespace").asText();
        String group = m.data.path("group").asText();
        String dataId = m.data.path("dataId").asText();
        String digest = m.data.path("digest").asText();
        String content = m.data.path("content").asText();
        ConfigKey key = new ConfigKey(namespace, group, dataId);

        Consumer<ContentEvent> cb = null;
        ContentEvent event = null;
        lock.lock();
        try {
            ConfigSub sub = configSubs.get(key);
            if (sub != null && !sub.digest.equals(digest)) {
                sub.digest = digest;
                cb = sub.cb;
                event = new ContentEvent(namespace, group, dataId, content, digest, false);
                if (cache != null) { // 容灾开启：额外缓存全量内容（默认只存 digest，省内存不变）
                    contentCache.put(key, new CachedConfig(namespace, group, dataId, digest, content));
                }
            }
        } finally {
            lock.unlock();
        }

        if (event != null && configPushHook != null) {
            try {
                configPushHook.accept(event); // 钩子在锁外执行（SDK 上层据此输出对比日志）
            } catch (RuntimeException e) {
                log.warn("mininacos: config push hook failed: {}", e.toString());
            }
        }
        if (cb != null && event != null) {
            cb.accept(event); // 回调在锁外执行
        }
        persistCache(); // 容灾开启时落盘最新快照（实现内防抖）
        ack(m.seq);
    }

    /** 处理服务推送：整体替换本地缓存后在锁外回调（传列表拷贝）；service.push 不回 ack。 */
    private void onServicePush(Message m) {
        if (m.data == null || !m.data.isObject()) {
            return; // 负载缺失/不合法：照 Go Unmarshal 失败直接丢弃
        }
        String namespace = m.data.path("namespace").asText();
        String serviceName = m.data.path("serviceName").asText();
        List<Instance> instances;
        try {
            instances = parseInstances(m.data.path("instances"));
        } catch (IllegalArgumentException e) {
            return; // 元素不合法：照 Go Unmarshal 失败直接丢弃
        }
        ServiceKey key = new ServiceKey(namespace, serviceName);

        Consumer<List<Instance>> cb = null;
        lock.lock();
        try {
            Consumer<List<Instance>> sub = serviceSubs.get(key);
            if (sub != null) {
                serviceCache.put(key, List.copyOf(instances)); // 整体替换
                cb = sub;
            }
        } finally {
            lock.unlock();
        }

        if (cb != null) {
            cb.accept(new ArrayList<>(instances)); // 拷贝，避免回调方改写内部缓存
        }
        persistCache(); // 容灾开启时落盘最新快照（实现内防抖）
    }

    /** 重连成功后重放全部订阅：config 带当前本地 digest（触发服务端差异推送），service 重发订阅帧。 */
    private void replayAll() {
        List<ConfigKey> configs;
        Map<ConfigKey, String> digests;
        List<ServiceKey> services;
        lock.lock();
        try {
            configs = new ArrayList<>(configSubs.size());
            digests = new LinkedHashMap<>(configSubs.size());
            for (Map.Entry<ConfigKey, ConfigSub> e : configSubs.entrySet()) {
                configs.add(e.getKey());
                digests.put(e.getKey(), e.getValue().digest);
            }
            services = new ArrayList<>(serviceSubs.keySet());
        } finally {
            lock.unlock();
        }

        for (ConfigKey k : configs) { // 锁外逐条重发；发送失败忽略（照 Go `_ =`），由下次重连再兜底
            try {
                tp.send(new Message(FRAME_CONFIG_SUBSCRIBE, seq.getAndIncrement(),
                        configSubscribeData(k.namespace(), k.group(), k.dataId(), digests.get(k))));
            } catch (RuntimeException e) {
                // 忽略
            }
        }
        for (ServiceKey k : services) {
            try {
                tp.send(new Message(FRAME_SERVICE_SUBSCRIBE, seq.getAndIncrement(),
                        serviceSubscribeData(k.namespace(), k.serviceName())));
            } catch (RuntimeException e) {
                // 忽略
            }
        }
    }

    /**
     * 发送订阅帧。容灾开启（cache != null）时，除传输已关闭外的发送失败（降级态未连接、
     * 连接瞬断）不视为订阅失败：订阅已登记入表，重连成功后由 replayAll 重放兜底
     * （design-m8 §1.2）。未开启容灾时原样透传异常，行为不变。
     */
    private void sendSubscribe(Message m) {
        try {
            tp.send(m);
        } catch (TransportClosedException e) {
            throw e; // 客户端已关闭：照抛
        } catch (MiniNacosException e) {
            if (cache == null) {
                throw e;
            }
            // 容灾开启：吞掉，靠重连重放兜底
        }
    }

    /** 把快照播种进内存缓存（design-m8 §1.2）：configSubs 不预建（还没订阅），
     *  配置内容留在 contentCache 等 subscribeConfig 时触发回调；服务实例直接进 serviceCache。 */
    private void seedSnapshot(Snapshot snapshot) {
        lock.lock();
        try {
            for (CachedConfig c : snapshot.configs) {
                contentCache.put(new ConfigKey(c.namespace, c.group, c.dataId), c);
            }
            for (CachedService svc : snapshot.services) {
                serviceCache.put(new ServiceKey(svc.namespace, svc.serviceName),
                        List.copyOf(svc.instances));
            }
        } finally {
            lock.unlock();
        }
    }

    /** 汇总当前内容缓存为一份快照。 */
    private Snapshot buildSnapshot() {
        lock.lock();
        try {
            List<CachedConfig> configs = new ArrayList<>(contentCache.values());
            List<CachedService> services = new ArrayList<>(serviceCache.size());
            for (Map.Entry<ServiceKey, List<Instance>> e : serviceCache.entrySet()) {
                services.add(new CachedService(e.getKey().namespace(), e.getKey().serviceName(),
                        e.getValue()));
            }
            return new Snapshot(Instant.now(), configs, services);
        } finally {
            lock.unlock();
        }
    }

    /** 容灾开启时把当前内存缓存交给 CacheStore 落盘（实现内防抖）；未开启时为空操作。 */
    private void persistCache() {
        if (cache == null) {
            return;
        }
        cache.save(buildSnapshot());
    }

    /** 对 push 回确认帧：data 为 {"seq":&lt;push 的 seq&gt;}（本期仅统计，不重试）。 */
    private void ack(long pushSeq) {
        ObjectNode data = Json.MAPPER.createObjectNode();
        data.put("seq", pushSeq);
        try {
            tp.send(new Message(FRAME_ACK, pushSeq, data));
        } catch (MiniNacosException e) {
            // ack 发送失败仅忽略（照 Go `_ =` 语义；未连接/已关闭由重连机制兜底）
        }
    }

    /** 解析 instances 负载；缺失/为 null 视为空列表（照 Go），元素不合法抛 IllegalArgumentException。 */
    private static List<Instance> parseInstances(JsonNode array) {
        if (array == null || array.isMissingNode() || array.isNull()) {
            return List.of();
        }
        return Json.MAPPER.convertValue(array, new TypeReference<List<Instance>>() { });
    }

    // 帧负载形状（design-m2 §6.1 data 形状列），字段与 Go 完全一致（camelCase）。

    /** config.subscribe / config.unsubscribe 负载；digest 非空才携带（照 Go omitempty）。 */
    private static ObjectNode configSubscribeData(String namespace, String group, String dataId,
                                                  String digest) {
        ObjectNode data = Json.MAPPER.createObjectNode();
        data.put("namespace", namespace);
        data.put("group", group);
        data.put("dataId", dataId);
        if (digest != null && !digest.isEmpty()) {
            data.put("digest", digest);
        }
        return data;
    }

    private static ObjectNode serviceSubscribeData(String namespace, String serviceName) {
        ObjectNode data = Json.MAPPER.createObjectNode();
        data.put("namespace", namespace);
        data.put("serviceName", serviceName);
        return data;
    }

    /** 唯一确定一条配置订阅（对应 Go dataKey）。 */
    private record ConfigKey(String namespace, String group, String dataId) { }

    /** 唯一确定一个服务订阅（对应 Go serviceKey）。 */
    private record ServiceKey(String namespace, String serviceName) { }

    /** 配置订阅项：digest 随推送原地更新（对应 Go configSub）。 */
    private static final class ConfigSub {
        String digest; // 本地已知内容指纹，push 到达时比对去重
        final Consumer<ContentEvent> cb;

        ConfigSub(String digest, Consumer<ContentEvent> cb) {
            this.digest = digest;
            this.cb = cb;
        }
    }
}
