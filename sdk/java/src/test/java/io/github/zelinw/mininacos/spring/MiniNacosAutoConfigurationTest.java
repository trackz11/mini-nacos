package io.github.zelinw.mininacos.spring;

import io.github.zelinw.mininacos.MiniNacosClient;
import io.github.zelinw.mininacos.api.Config;
import io.github.zelinw.mininacos.api.ConfigService;
import io.github.zelinw.mininacos.api.NamingService;
import io.github.zelinw.mininacos.session.ContentEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.file.Path;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * MiniNacosAutoConfiguration 装配测试（ApplicationContextRunner）。
 * 不可用 failover 的用例统一指向无监听端口 127.0.0.1:1 并开启 failover 快照目录
 * （降级启动，dial 失败不抛，context 才能起来）。
 */
class MiniNacosAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(MiniNacosAutoConfiguration.class));

    @Test
    void assemblesClientConfigNamingBeans(@TempDir Path tmp) {
        runner.withPropertyValues(
                        "mininacos.server-addr=127.0.0.1:1",
                        "mininacos.failover-cache-dir=" + tmp)
                .run(context -> {
                    assertThat(context).hasSingleBean(MiniNacosClient.class);
                    assertThat(context).hasSingleBean(ConfigService.class);
                    assertThat(context).hasSingleBean(NamingService.class);
                });
    }

    @Test
    void missingServerAddrFailsContext() {
        // server-addr 必填：缺失时 toConfig() 抛 IllegalStateException，context 启动失败
        runner.run(context -> assertThat(context).hasFailed());
    }

    @Test
    void userConfigServiceOverridesDefault(@TempDir Path tmp) {
        runner.withUserConfiguration(CustomConfigConfig.class)
                .withPropertyValues(
                        "mininacos.server-addr=127.0.0.1:1",
                        "mininacos.failover-cache-dir=" + tmp)
                .run(context -> {
                    // @ConditionalOnMissingBean 让位于用户自定义 ConfigService
                    assertThat(context).hasSingleBean(ConfigService.class);
                    assertThat(context).getBean(ConfigService.class)
                            .isInstanceOf(CustomConfigService.class);
                    // 默认客户端 bean 仍在
                    assertThat(context).hasSingleBean(MiniNacosClient.class);
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomConfigConfig {

        @Bean
        ConfigService customConfigService() {
            return new CustomConfigService();
        }
    }

    /** 用户自定义实现：装配测试不触达网络，方法体一律不支持。 */
    static class CustomConfigService implements ConfigService {

        @Override
        public Config get(String namespace, String group, String dataId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Config get(String dataId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void listen(String namespace, String group, String dataId,
                           Consumer<ContentEvent> onChange) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void listen(String dataId, Consumer<ContentEvent> onChange) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void unlisten(String namespace, String group, String dataId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public void unlisten(String dataId) {
            throw new UnsupportedOperationException();
        }
    }
}
