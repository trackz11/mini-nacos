package io.github.zelinw.mininacos;

import io.github.zelinw.mininacos.api.Config;
import io.github.zelinw.mininacos.api.Picker;
import io.github.zelinw.mininacos.session.ContentEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * 傻瓜式静态门面（design-m9 §12）：屏蔽创建 client / listen 回调 / 线程语义 / 生命周期，
 * 业务代码一行拿到热更新句柄：
 * <pre>
 *     MiniNacos.init(ClientConfig.builder().serverAddr("127.0.0.1:8848").build());
 *     ConfigHolder&lt;AppConfig&gt; holder = MiniNacos.loadAndListen("app.json", AppConfig.class);
 *     AppConfig cfg = holder.get();   // 任何时刻读最新值；首次成功加载前为 null
 * </pre>
 *
 * <p>生命周期：init 创建应用级单例 {@link MiniNacosClient} 并注册 JVM shutdown hook 兜底关闭；
 * 重复 init 抛 {@link IllegalStateException}；close 幂等，close 后可再次 init。
 * 进阶需求走逃生舱 {@link #client()}（Spring 场景建议直接用 Boot 自动装配，design-m9 §8）。
 *
 * <p>取值顺序（design-m9 §12.3）：先 HTTP 拉当前值（配置未发布/服务端暂不可达是常态，
 * warn 不抛），成功且解码成功则 holder 置初值；再挂 listen（仅发送失败原样抛出），
 * 之后推送与快照播种走同一条「解码 → 原子替换」路径，解码失败保留旧值。
 */
public final class MiniNacos {

    private static final Logger log = LoggerFactory.getLogger(MiniNacos.class);

    /** 应用级单例；volatile 保证 init 后跨线程可见、close 后立即可见。 */
    private static volatile MiniNacosClient client;
    /** init 时的配置引用：services() 的缺省 namespace 取自这里（design-m9 §12.6）。 */
    private static volatile ClientConfig initConfig;
    /** init 守护：CAS 占用防并发双 init；close 归还以允许再次 init（design-m9 §12.4）。 */
    private static final AtomicBoolean guard = new AtomicBoolean(false);
    /**
     * 内容级注册表：(ns, group, dataId) → holder，首次访问触发「REST 拉初值 + 挂监听」，
     * 之后 get 全内存（design-m9 §12.5）。String 原样存储（identity 解码，无解码环节）。
     */
    private static final ConcurrentHashMap<ConfigCoord, ConfigHolder<String>> configs =
            new ConcurrentHashMap<>();
    /** 服务目录注册表：ns → (serviceName → Picker)，首次访问经 naming().subscribe 建订阅（design-m9 §12.6）。 */
    private static final ConcurrentHashMap<String, ConcurrentHashMap<String, Picker>> pickers =
            new ConcurrentHashMap<>();

    /** 内容级注册表键（design-m9 §12.5）。 */
    private record ConfigCoord(String namespace, String group, String dataId) {
    }

    private MiniNacos() {
    }

    /**
     * 创建应用级单例客户端并注册 JVM shutdown hook；重复 init 抛
     * {@code IllegalStateException}，close 后可再次 init。
     */
    public static void init(ClientConfig config) {
        Objects.requireNonNull(config, "config");
        if (!guard.compareAndSet(false, true)) {
            throw new IllegalStateException("MiniNacos already initialized; call close() before init() again");
        }
        MiniNacosClient created;
        try {
            created = MiniNacosClient.create(config);
        } catch (RuntimeException e) {
            guard.set(false); // 创建失败归还守护，允许修正配置后重试 init
            throw e;
        }
        // 先记配置再发布 client：services() 读缺省 namespace 时必然可见（volatile 写序）
        initConfig = config;
        client = created;
        // JVM 退出兜底关闭（停心跳/尽力注销/flush 快照）；close 幂等，重复注册的 hook 无副作用
        Thread hook = new Thread(MiniNacos::close, "mininacos-shutdown");
        Runtime.getRuntime().addShutdownHook(hook);
        log.info("MiniNacos initialized, serverAddr={}", config.serverAddr());
    }

    /** 关闭并释放单例；幂等，未 init 时为无操作。close 后可再次 init。 */
    public static void close() {
        MiniNacosClient current = client;
        if (current == null) {
            return;
        }
        // 先摘引用再关闭：并发侧立即可见"已关闭"，且 MiniNacosClient.close 自身幂等
        client = null;
        guard.set(false);
        current.close();
        log.info("MiniNacos closed");
    }

    /** 底层客户端逃生舱；未 init（或已 close）时返回 null。 */
    public static MiniNacosClient client() {
        return client;
    }

    /** loadAndListen(dataId, Class)：缺省 namespace/group，JSON 反序列化。 */
    public static <T> ConfigHolder<T> loadAndListen(String dataId, Class<T> type) {
        return loadAndListen("", "", dataId, jsonDecoder(type), null);
    }

    /** loadAndListen(ns, group, dataId, Class)：显式三元组，JSON 反序列化。 */
    public static <T> ConfigHolder<T> loadAndListen(String namespace, String group,
                                                    String dataId, Class<T> type) {
        return loadAndListen(namespace, group, dataId, jsonDecoder(type), null);
    }

    /**
     * loadAndListen(dataId, decoder)：自定义解码（yaml/properties 由用户解析，SDK 不加依赖）；
     * decoder 返回 null 视同解码失败（保留旧值）。
     */
    public static <T> ConfigHolder<T> loadAndListen(String dataId, Function<String, T> decoder) {
        return loadAndListen("", "", dataId, decoder, null);
    }

    /** loadAndListen(dataId, Class, onChange)：每次推送成功替换后回调（分发线程上，勿阻塞）。 */
    public static <T> ConfigHolder<T> loadAndListen(String dataId, Class<T> type, Consumer<T> onChange) {
        return loadAndListen("", "", dataId, jsonDecoder(type), onChange);
    }

    // ---------- 内容级傻瓜 get / 分组门面 / 服务目录（design-m9 §12.5/§12.6） ----------

    /**
     * 内容级读取（缺省 namespace/group）：连 holder 都不用持有，按坐标直接取内容。
     * 首次访问同步 HTTP 拉初值并挂监听（拉不到不抛，返回 null 等推送/快照兜底），
     * 之后永远 O(1) 内存读，推送到达自动整体替换（String 原样存储，无解码环节）。
     * 重复 get 同一坐标幂等复用；未 init（或已 close）抛 {@link IllegalStateException}。
     */
    public static String get(String dataId) {
        return get("", "", dataId);
    }

    /** 内容级读取（完整三元组）：坐标与 {@link #get(String)} 同一注册表，互不串。 */
    public static String get(String namespace, String group, String dataId) {
        return holderOf(namespace, group, dataId).get();
    }

    /** 分组门面：固定 (namespace, group)，业务按 dataId 取内容；与 get 同一注册表，无额外状态。 */
    public static ConfigGroup group(String namespace, String group) {
        requireClient();
        return new ConfigGroup(namespace, group);
    }

    /**
     * 服务目录（namespace 取 init 时 ClientConfig 的 namespace；服务无 group，两级坐标）。
     * 跨命名空间的服务发现请为每个 namespace 各建一个 client（命名空间是 client 级隔离）。
     */
    public static ServiceDirectory services() {
        requireClient();
        ClientConfig cfg = initConfig;
        return new ServiceDirectory(cfg != null ? cfg.namespace() : ClientConfig.DEFAULT_NAMESPACE);
    }

    /**
     * 包内：取（或首次建）坐标对应的 holder；{@link ConfigGroup} 转调同一注册表。
     * 坐标先归一化（空 namespace → init 配置的 namespace，空 group → DEFAULT_GROUP），
     * 保证 get("id") 与 get("public","DEFAULT_GROUP","id") 命中同一缓存条目；
     * computeIfAbsent 保证同坐标只 load + listen 一次，holder 原子发布。
     */
    static ConfigHolder<String> holderOf(String namespace, String group, String dataId) {
        requireClient(); // 先校验已 init，未 init 抛 IllegalStateException
        String ns = (namespace == null || namespace.isBlank())
                ? initConfig.namespace() : namespace;
        String grp = (group == null || group.isBlank())
                ? io.github.zelinw.mininacos.session.Session.DEFAULT_GROUP : group;
        return configs.computeIfAbsent(new ConfigCoord(ns, grp, dataId),
                coord -> loadAndListen(coord.namespace(), coord.group(), coord.dataId(),
                        Function.identity(), null));
    }

    /** 包内：取（或首次建）服务对应的 Picker；{@link ServiceDirectory} 转调。 */
    static Picker pickerOf(String namespace, String serviceName) {
        MiniNacosClient c = requireClient();
        // 首次访问建订阅（onChanged 传 null：DefaultNamingService 推送回调已自动整体 replace Picker）
        return pickers.computeIfAbsent(namespace, ns -> new ConcurrentHashMap<>())
                .computeIfAbsent(serviceName, svc -> c.naming().subscribe(svc, null));
    }

    // ---------- 内部：全量收敛在「先拉初值、再挂监听」一条路径上（design-m9 §12.3） ----------

    private static <T> ConfigHolder<T> loadAndListen(String namespace, String group, String dataId,
                                                     Function<String, T> decoder, Consumer<T> onChange) {
        MiniNacosClient c = requireClient();
        ConfigHolder<T> holder = new ConfigHolder<>();
        // 1. 先 HTTP 拉当前值：未发布/不可达是常态，warn 不抛，等推送兜底
        loadInitial(c, holder, namespace, group, dataId, decoder);
        // 2. 再挂 listen：仅发送失败（未开容灾且未连接）原样抛出
        c.config().listen(namespace, group, dataId, ev -> onPush(holder, decoder, onChange, ev));
        return holder;
    }

    /** 拉初值：拉到且解码成功 → holder 置初值；其余情况 warn 保留 null。 */
    private static <T> void loadInitial(MiniNacosClient client, ConfigHolder<T> holder,
                                        String namespace, String group, String dataId,
                                        Function<String, T> decoder) {
        String content;
        try {
            Config cfg = client.config().get(namespace, group, dataId);
            content = cfg.content;
        } catch (MiniNacosException e) {
            // NotFoundException 与其他 MiniNacosException 一律不抛（design-m9 §12.3）
            log.warn("load config {}/{}/{} failed, wait for push: {}",
                    namespace, group, dataId, e.getMessage());
            return;
        }
        T value = decode(dataId, decoder, content);
        if (value != null) {
            holder.set(value);
        }
    }

    /** 推送回调（session 分发线程）：解码成功才整体替换；onChange 在替换后调用且异常只 warn。 */
    private static <T> void onPush(ConfigHolder<T> holder, Function<String, T> decoder,
                                   Consumer<T> onChange, ContentEvent ev) {
        T value = decode(ev.dataId, decoder, ev.content);
        if (value == null) {
            return; // 解码失败：warn 已记，保留旧值
        }
        holder.replace(value);
        if (onChange != null) {
            try {
                onChange.accept(value);
            } catch (Exception e) {
                // 回调异常不影响 holder 与分发线程（design-m9 §12.1：勿阻塞）
                log.warn("onChange callback for config {} failed: {}", ev.dataId, e.getMessage());
            }
        }
    }

    /** 解码 content；任何失败 warn 后返回 null（坏配置不清空线上配置，design-m9 §12.2）。 */
    private static <T> T decode(String dataId, Function<String, T> decoder, String content) {
        try {
            return decoder.apply(content);
        } catch (Exception e) {
            log.warn("decode config {} failed, keep last value: {}", dataId, e.getMessage());
            return null;
        }
    }

    /** Class 版统一转 decoder：Json.MAPPER 逐值解码（design-m9 §12.1 重载族）。 */
    private static <T> Function<String, T> jsonDecoder(Class<T> type) {
        return content -> {
            try {
                return Json.MAPPER.readValue(content, type);
            } catch (IOException e) {
                throw new MiniNacosException("decode json to " + type.getSimpleName() + ": " + e.getMessage(), e);
            }
        };
    }

    private static MiniNacosClient requireClient() {
        MiniNacosClient current = client;
        if (current == null) {
            throw new IllegalStateException("MiniNacos not initialized; call init(config) first");
        }
        return current;
    }
}
