package io.github.zelinw.mininacos;

import io.github.zelinw.mininacos.api.Picker;
import io.github.zelinw.mininacos.session.Instance;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * 服务目录（design-m9 §12.6，与内容级 get 对称的 Naming 傻瓜层）：按服务名直接拿
 * 「当前实例列表 / 挑一个实例」，SDK 内部订阅一次并持续维护，实例增删、健康翻转、
 * 权重热调自动反映到后续调用：
 * <pre>
 *     ServiceDirectory prod = MiniNacos.services("prod");
 *     List&lt;Instance&gt; list = prod.instances("user-service"); // 缓存快照；首批推送前为空列表
 *     Optional&lt;Instance&gt; one = prod.pick("user-service");   // 按配置策略挑一个健康实例
 * </pre>
 *
 * <p>不可变：只持 namespace 一个引用。首次访问某服务名时经
 * {@code client().naming().subscribe(serviceName, null)} 建订阅（推送到达由
 * DefaultNamingService 的回调整体 replace 进 Picker），之后 instances/pick 全内存。
 * 首批推送前 instances 为空列表、pick 为 empty；健康过滤、失败冷却与挑选策略
 * （默认平滑 WRR）全部继承 {@link Picker} 语义，不新增任何订阅机制。
 * 未 init（或已 close）时调用方法抛 {@link IllegalStateException}，与 MiniNacos.get 一致。
 */
public final class ServiceDirectory {

    private final String namespace;

    /** 包内构造：只允许 MiniNacos 门面创建。 */
    ServiceDirectory(String namespace) {
        this.namespace = namespace;
    }

    /** 当前实例列表快照（最近一次推送；拷贝）；首次调用建立订阅，首批推送前为空列表。 */
    public List<Instance> instances(String serviceName) {
        return picker(serviceName).instances();
    }

    /** 按配置策略挑一个健康实例；无可用实例（含首批推送前）返回 empty。 */
    public Optional<Instance> pick(String serviceName) {
        return picker(serviceName).pick();
    }

    /** 转调 MiniNacos 注册表：同 (ns, serviceName) 复用同一 Picker。 */
    private Picker picker(String serviceName) {
        Objects.requireNonNull(serviceName, "serviceName");
        return MiniNacos.pickerOf(namespace, serviceName);
    }
}
