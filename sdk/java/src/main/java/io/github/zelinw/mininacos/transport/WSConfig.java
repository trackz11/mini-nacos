package io.github.zelinw.mininacos.transport;

import javax.net.ssl.SSLContext;
import java.time.Duration;

/**
 * WebSocketTransport 参数（对应 Go SDK transport.WSConfig）。
 * 不可变值对象，由门面层从 ClientConfig 映射构造。
 */
public final class WSConfig {

    /** 服务地址 host:port；servers 非 null 时忽略，连接 ws://&lt;addr&gt;/ws。 */
    public final String addr;
    /** 多服务端地址；null = 单地址模式。 */
    public final Servers servers;
    /** 鉴权 token；非空时拨号 URL 追加 ?token=&lt;url-encoded&gt;。 */
    public final String token;
    public final Duration backoffMin;
    public final Duration backoffMax;
    /** ping 周期；同时决定读空闲超时（3 倍）。 */
    public final Duration pingInterval;
    /** 退避抖动幅度（0.2 = ±20%）。 */
    public final double jitter;
    /** 非空 = wss + 该 SSLContext（design-m7 TLS）。 */
    public final SSLContext sslContext;
    /**
     * 首连全部地址失败后不放弃，转后台按退避持续重试（容灾降级启动，design-m8 §1.2）；
     * dial 仍抛最后一次错误，成功后触发 onReconnect。缺省 false。
     */
    public final boolean retryForever;
    /** 单帧写等待与握手超时。 */
    public final Duration requestTimeout;

    public WSConfig(String addr, Servers servers, String token,
                    Duration backoffMin, Duration backoffMax, Duration pingInterval,
                    double jitter, SSLContext sslContext, boolean retryForever,
                    Duration requestTimeout) {
        this.addr = addr;
        this.servers = servers;
        this.token = token;
        this.backoffMin = backoffMin;
        this.backoffMax = backoffMax;
        this.pingInterval = pingInterval;
        this.jitter = jitter;
        this.sslContext = sslContext;
        this.retryForever = retryForever;
        this.requestTimeout = requestTimeout;
    }

    /** 缺省参数：1s 起退避、×2、上限 30s、±20% 抖动、20s ping、5s 写超时。 */
    public static WSConfig defaults(String addr) {
        return new WSConfig(addr, null, "",
                Duration.ofSeconds(1), Duration.ofSeconds(30), Duration.ofSeconds(20),
                0.2, null, false, Duration.ofSeconds(5));
    }
}
