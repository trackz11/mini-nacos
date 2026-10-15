package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.session.Instance;

import java.util.List;
import java.util.function.Consumer;

/**
 * 服务注册、自动心跳与订阅（对应 Go SDK Naming）。
 *
 * <p>register 启动周期心跳（默认 5s，见 ClientConfig.heartbeatInterval）；
 * 心跳收到 404 自动重新注册；同实例重复注册先停旧心跳。
 * 生命周期与所属 MiniNacosClient 绑定，close 时统一停心跳并尽力注销。
 */
public interface NamingService {

    /** 注册实例并启动自动心跳；服务端异常抛 MiniNacosException 子类。 */
    void register(String serviceName, String ip, int port);

    /** 同 {@link #register(String, String, int)}，可指定权重与元数据。 */
    void register(String serviceName, String ip, int port, RegisterOptions options);

    /** 注销实例并停止对应心跳。 */
    void deregister(String serviceName, String ip, int port);

    /**
     * 订阅服务实例列表：经会话层推送，返回的 Picker 立即可用
     * （首个推送到达前实例列表为空）；onChanged 可为 null。
     * 订阅与 Client 生命周期绑定，随 close 一并结束。
     */
    Picker subscribe(String serviceName, Consumer<List<Instance>> onChanged);
}
