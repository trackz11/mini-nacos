package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.transport.Servers;

import javax.net.ssl.SSLContext;
import java.time.Duration;

/**
 * HttpApi 的包内工厂：根包门面（MiniNacosClient）无法直接访问包私有的
 * HttpApi 构造器，经此桥接（design-m9 §7 装配缝）。
 */
public final class HttpApiFactory {

    private HttpApiFactory() {
    }

    public static HttpApi create(Servers servers, String token, SSLContext sslContext,
                                 Duration requestTimeout) {
        return new HttpApi(servers, token, sslContext, requestTimeout);
    }
}
