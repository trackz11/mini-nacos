package io.github.zelinw.mininacos.spring;

import io.github.zelinw.mininacos.MiniNacosClient;
import io.github.zelinw.mininacos.api.ConfigService;
import io.github.zelinw.mininacos.api.NamingService;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot 3 自动装配：classpath 有本 jar + spring-boot 即生效。
 * 暴露 MiniNacosClient（destroyMethod=close，停心跳/尽力注销/flush 快照）、
 * ConfigService、NamingService 三个 bean，均 @ConditionalOnMissingBean 可覆盖。
 */
@AutoConfiguration
@ConditionalOnClass(MiniNacosClient.class)
@EnableConfigurationProperties(MiniNacosProperties.class)
public class MiniNacosAutoConfiguration {

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean
    public MiniNacosClient miniNacosClient(MiniNacosProperties properties) {
        return MiniNacosClient.create(properties.toConfig());
    }

    @Bean
    @ConditionalOnMissingBean
    public ConfigService miniNacosConfigService(MiniNacosClient client) {
        return client.config();
    }

    @Bean
    @ConditionalOnMissingBean
    public NamingService miniNacosNamingService(MiniNacosClient client) {
        return client.naming();
    }
}
