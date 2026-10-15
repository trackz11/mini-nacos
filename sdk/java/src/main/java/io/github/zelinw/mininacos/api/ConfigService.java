package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.session.ContentEvent;

import java.util.function.Consumer;

/**
 * 配置中心 API（对应 Go SDK ConfigAPI）：单次拉取与监听热更新。
 *
 * <p>namespace/group 传空串或使用单参重载时取缺省值（客户端缺省 namespace /
 * DEFAULT_GROUP）。回调在会话分发线程上执行，不要在其中做慢操作。
 */
public interface ConfigService {

    /** HTTP 单次拉取配置；不存在抛 {@code NotFoundException}。 */
    Config get(String namespace, String group, String dataId);

    /** get(defaultNamespace, DEFAULT_GROUP, dataId) 的便捷重载。 */
    Config get(String dataId);

    /**
     * 经会话层监听配置变更；内容真实变化（digest 不同）时触发回调。
     * 同一 dataId 重复 listen：替换回调并重放订阅帧。
     */
    void listen(String namespace, String group, String dataId, Consumer<ContentEvent> onChange);

    /** listen(defaultNamespace, DEFAULT_GROUP, dataId, onChange) 的便捷重载。 */
    void listen(String dataId, Consumer<ContentEvent> onChange);

    /** 取消监听。 */
    void unlisten(String namespace, String group, String dataId);

    /** unlisten(defaultNamespace, DEFAULT_GROUP, dataId) 的便捷重载。 */
    void unlisten(String dataId);
}
