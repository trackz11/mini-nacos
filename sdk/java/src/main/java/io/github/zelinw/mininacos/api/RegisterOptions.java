package io.github.zelinw.mininacos.api;

import java.util.Map;

/**
 * 实例注册参数（对应 Go SDK 的 WithWeight / WithMetadata 选项）。
 * 不可变；weight &lt;= 0 时由服务端取缺省 1.0。
 */
public final class RegisterOptions {

    public final double weight;
    public final Map<String, String> metadata;

    private RegisterOptions(double weight, Map<String, String> metadata) {
        this.weight = weight;
        this.metadata = metadata;
    }

    public static RegisterOptions defaults() {
        return new RegisterOptions(0, Map.of());
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {

        private double weight;
        private Map<String, String> metadata = Map.of();

        private Builder() {
        }

        /** 实例权重；&lt;=0 时由服务端取缺省 1.0。 */
        public Builder weight(double weight) {
            this.weight = weight;
            return this;
        }

        /** 实例元数据（内部拷贝，构建后修改原 map 无影响）。 */
        public Builder metadata(Map<String, String> metadata) {
            this.metadata = Map.copyOf(metadata);
            return this;
        }

        public RegisterOptions build() {
            return new RegisterOptions(weight, metadata);
        }
    }
}
