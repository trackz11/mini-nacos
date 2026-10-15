package io.github.zelinw.mininacos;

import java.util.concurrent.atomic.AtomicReference;

/**
 * 配置热更新句柄（对应 Go 版 config-holder 的指针换指向语义，design-m9 §12.2）。
 *
 * <p>holder 引用终身不变；内部 {@link AtomicReference} 整体替换，T 必须按不可变设计
 * （record / 全 final 字段）。读侧 {@link #get()} 无锁，拿到的永远是完整一致的快照；
 * 解码失败时保留旧值（坏配置不清空线上配置）。
 *
 * <p>不可继承、不可由应用 new：实例由 {@link MiniNacos#loadAndListen} 门面创建。
 */
public final class ConfigHolder<T> {

    private final AtomicReference<T> value = new AtomicReference<>();

    /** 包内构造：只允许 MiniNacos 门面创建。 */
    ConfigHolder() {
    }

    /** 当前值；首次成功加载前为 null。 */
    public T get() {
        return value.get();
    }

    /** 当前值；尚未加载到（null）时返回 fallback。 */
    public T getOrDefault(T fallback) {
        T v = value.get();
        return v != null ? v : fallback;
    }

    /** 置初值（loadAndListen 首次拉取成功后）；包内可见，与 {@link #replace} 同为整体替换。 */
    void set(T value) {
        this.value.set(value);
    }

    /** 替换为新值（推送/快照播种到达且解码成功后）；包内可见，与 {@link #set} 同为整体替换。 */
    void replace(T value) {
        this.value.set(value);
    }
}
