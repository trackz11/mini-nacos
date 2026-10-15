package io.github.zelinw.mininacos.spring;

import org.springframework.context.annotation.Import;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * 非 Boot 的纯 Spring 接入点：配合用户自定义的 ClientConfig @Bean 使用。
 *
 * <pre>{@code
 * @Configuration
 * @EnableMiniNacos
 * class AppConfig {
 *     @Bean ClientConfig miniNacosConfig() {
 *         return ClientConfig.builder().serverAddr("127.0.0.1:8848").build();
 *     }
 * }
 * }</pre>
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Import(MiniNacosConfiguration.class)
public @interface EnableMiniNacos {
}
