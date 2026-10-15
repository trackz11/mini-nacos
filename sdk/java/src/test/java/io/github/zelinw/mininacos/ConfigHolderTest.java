package io.github.zelinw.mininacos;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * ConfigHolder 单元测试：set/get/getOrDefault/replace 语义，不依赖网络。
 * 构造器包内可见，测试与主类同包可直接 new。
 */
class ConfigHolderTest {

    @Test
    void initialValueIsNullAndFallbackApplies() {
        ConfigHolder<String> holder = new ConfigHolder<>();
        assertThat(holder.get()).isNull();
        assertThat(holder.getOrDefault("fallback")).isEqualTo("fallback");
    }

    @Test
    void setThenGetAndFallbackSkipped() {
        ConfigHolder<String> holder = new ConfigHolder<>();
        holder.set("v1");
        assertThat(holder.get()).isEqualTo("v1");
        assertThat(holder.getOrDefault("fallback")).isEqualTo("v1"); // 已有值时不走 fallback
    }

    @Test
    void replaceSwapsWholeValue() {
        ConfigHolder<List<String>> holder = new ConfigHolder<>();
        holder.set(List.of("a"));
        holder.replace(List.of("a", "b"));
        assertThat(holder.get()).containsExactly("a", "b");
    }

    @Test
    void replaceWithNullClearsValue() {
        ConfigHolder<String> holder = new ConfigHolder<>();
        holder.set("v");
        holder.replace(null);
        assertThat(holder.get()).isNull();
        assertThat(holder.getOrDefault("fallback")).isEqualTo("fallback");
    }
}
