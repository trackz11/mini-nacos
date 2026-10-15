package io.github.zelinw.mininacos;

/**
 * 配置分组门面（design-m9 §12.5）：把 (namespace, group) 固定下来，业务按 dataId 取内容，
 * 少写两个参数：
 * <pre>
 *     ConfigGroup pay = MiniNacos.group("prod", "PAY");
 *     String rate = pay.get("rate.yaml");                    // 等价 MiniNacos.get("prod", "PAY", "rate.yaml")
 *     ConfigHolder&lt;String&gt; h = pay.holder("rate.yaml");      // 需要感知初值/null 时拿底层 holder
 * </pre>
 *
 * <p>不可变无状态包装：只持 ns/group 两个引用，get/holder 直接转调 {@link MiniNacos}
 * 的内容级注册表——同一坐标与 {@code MiniNacos.get} 返回同一 holder，无额外缓存与订阅状态。
 * 实例经 {@link MiniNacos#group(String, String)} 创建（包内构造）；
 * 未 init（或已 close）时调用方法抛 {@link IllegalStateException}，与 MiniNacos.get 一致。
 */
public final class ConfigGroup {

    private final String namespace;
    private final String group;

    /** 包内构造：只允许 MiniNacos 门面创建。 */
    ConfigGroup(String namespace, String group) {
        this.namespace = namespace;
        this.group = group;
    }

    /** 当前内容；等价 {@code MiniNacos.get(namespace, group, dataId)}，首次成功加载前为 null。 */
    public String get(String dataId) {
        return MiniNacos.holderOf(namespace, group, dataId).get();
    }

    /** 底层热更新句柄；与 {@link #get(String)} 同一 holder，需要 getOrDefault 时用。 */
    public ConfigHolder<String> holder(String dataId) {
        return MiniNacos.holderOf(namespace, group, dataId);
    }
}
