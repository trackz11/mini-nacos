package io.github.zelinw.mininacos.spring;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.MiniNacosClient;
import io.github.zelinw.mininacos.api.ConfigService;
import io.github.zelinw.mininacos.api.NamingService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * 纯 Spring（非 Boot）装配：用户定义一个 {@link ClientConfig} @Bean，
 * 再标注 {@link EnableMiniNacos @EnableMiniNacos} 即得三个 bean。
 */
@Configuration(proxyBeanMethods = false)
public class MiniNacosConfiguration {

    @Bean(destroyMethod = "close")
    public MiniNacosClient miniNacosClient(ClientConfig clientConfig) {
        return MiniNacosClient.create(clientConfig);
    }

    @Bean
    public ConfigService miniNacosConfigService(MiniNacosClient client) {
        return client.config();
    }

    @Bean
    public NamingService miniNacosNamingService(MiniNacosClient client) {
        return client.naming();
    }
}
