package io.github.zelinw.mininacos.session;

/**
 * 容灾快照存取契约（对应 Go SDK session.CacheStore，design-m8 §1.2）。
 * 实现负责持久化与加载；save 的失败仅记日志，绝不影响在线链路。
 */
public interface CacheStore {

    /**
     * 读取快照；无文件或损坏返回 empty（损坏仅记日志，不阻断启动）。
     */
    java.util.Optional<Snapshot> load();

    /** 落盘快照；实现须自行防抖/记日志。 */
    void save(Snapshot snapshot);

    /** 关闭：落盘防抖窗口内未写的最后变更；缺省空操作。 */
    default void close() {
    }
}
