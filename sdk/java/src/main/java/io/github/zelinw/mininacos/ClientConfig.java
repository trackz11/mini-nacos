package io.github.zelinw.mininacos;

import javax.net.ssl.KeyManager;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * 客户端不可变配置（对应 Go SDK 的一组 With* Option）。
 * 经 {@link #builder()} 构造；缺省值与 Go SDK 一致（design-m9 §2）。
 */
public final class ClientConfig {

    /** 未显式指定 namespace 时的缺省值（与服务端一致）。 */
    public static final String DEFAULT_NAMESPACE = "public";
    /** 注册后的心跳周期缺省值。 */
    public static final Duration DEFAULT_HEARTBEAT_INTERVAL = Duration.ofSeconds(5);
    /** WS 重连退避缺省区间。 */
    public static final Duration DEFAULT_BACKOFF_MIN = Duration.ofSeconds(1);
    public static final Duration DEFAULT_BACKOFF_MAX = Duration.ofSeconds(30);
    /** ping 周期缺省值（读空闲超时 = 3 倍）。 */
    public static final Duration DEFAULT_PING_INTERVAL = Duration.ofSeconds(20);
    /** HTTP 请求与 WS 写/握手超时缺省值。 */
    public static final Duration DEFAULT_REQUEST_TIMEOUT = Duration.ofSeconds(5);

    private final String serverAddr;
    private final List<String> backupServers;
    private final String namespace;
    private final String token;
    private final Duration heartbeatInterval;
    private final Duration backoffMin;
    private final Duration backoffMax;
    private final Duration pingInterval;
    private final Duration requestTimeout;
    private final io.github.zelinw.mininacos.api.PickerStrategy pickerStrategy;
    private final SSLContext sslContext;
    private final Path failoverCacheDir;

    private ClientConfig(Builder b) {
        if (b.serverAddr == null || b.serverAddr.isBlank()) {
            throw new MiniNacosException("serverAddr is required");
        }
        this.serverAddr = b.serverAddr;
        this.backupServers = List.copyOf(b.backupServers);
        this.namespace = b.namespace;
        this.token = b.token;
        this.heartbeatInterval = b.heartbeatInterval;
        this.backoffMin = b.backoffMin;
        this.backoffMax = b.backoffMax;
        this.pingInterval = b.pingInterval;
        this.requestTimeout = b.requestTimeout;
        this.pickerStrategy = b.pickerStrategy;
        this.sslContext = b.sslContext;
        this.failoverCacheDir = b.failoverCacheDir;
    }

    public static Builder builder() {
        return new Builder();
    }

    /** 服务地址 host:port（如 "127.0.0.1:8848"）。 */
    public String serverAddr() {
        return serverAddr;
    }

    /** 备份服务地址（已过滤空串）；当前地址失败时轮换重试。 */
    public List<String> backupServers() {
        return backupServers;
    }

    /** 缺省 namespace，各 API 未显式传参时使用。 */
    public String namespace() {
        return namespace;
    }

    /** 鉴权 token：HTTP 请求加 Authorization: Bearer，WS 拨号 URL 追加 ?token=。 */
    public String token() {
        return token;
    }

    /** 注册后的心跳周期。 */
    public Duration heartbeatInterval() {
        return heartbeatInterval;
    }

    /** WS 重连退避区间（指数 ×2 封顶）。 */
    public Duration backoffMin() {
        return backoffMin;
    }

    public Duration backoffMax() {
        return backoffMax;
    }

    /** WS ping 周期；读空闲超时为其 3 倍。 */
    public Duration pingInterval() {
        return pingInterval;
    }

    /** HTTP 请求与 WS 单帧写/握手超时。 */
    public Duration requestTimeout() {
        return requestTimeout;
    }

    /** 服务订阅返回的 Picker 策略。 */
    public io.github.zelinw.mininacos.api.PickerStrategy pickerStrategy() {
        return pickerStrategy;
    }

    /** 非空 = TLS：HTTP 基址切 https、WS 拨号切 wss（design-m7）。 */
    public SSLContext sslContext() {
        return sslContext;
    }

    /** 非空 = 开启本地容灾快照（design-m8 §1：降级启动 + 播种 + 防抖落盘）。 */
    public Path failoverCacheDir() {
        return failoverCacheDir;
    }

    public static final class Builder {

        private String serverAddr;
        private final List<String> backupServers = new ArrayList<>();
        private String namespace = DEFAULT_NAMESPACE;
        private String token = "";
        private Duration heartbeatInterval = DEFAULT_HEARTBEAT_INTERVAL;
        private Duration backoffMin = DEFAULT_BACKOFF_MIN;
        private Duration backoffMax = DEFAULT_BACKOFF_MAX;
        private Duration pingInterval = DEFAULT_PING_INTERVAL;
        private Duration requestTimeout = DEFAULT_REQUEST_TIMEOUT;
        private io.github.zelinw.mininacos.api.PickerStrategy pickerStrategy =
                io.github.zelinw.mininacos.api.PickerStrategy.SMOOTH_WRR;
        private SSLContext sslContext;
        private Path failoverCacheDir;

        private Builder() {
        }

        public Builder serverAddr(String serverAddr) {
            this.serverAddr = serverAddr;
            return this;
        }

        public Builder backupServers(String... addrs) {
            for (String a : addrs) {
                if (a != null && !a.isBlank()) {
                    backupServers.add(a);
                }
            }
            return this;
        }

        public Builder namespace(String namespace) {
            this.namespace = namespace;
            return this;
        }

        public Builder token(String token) {
            this.token = token;
            return this;
        }

        public Builder heartbeatInterval(Duration interval) {
            this.heartbeatInterval = interval;
            return this;
        }

        public Builder backoff(Duration min, Duration max) {
            this.backoffMin = min;
            this.backoffMax = max;
            return this;
        }

        public Builder pingInterval(Duration interval) {
            this.pingInterval = interval;
            return this;
        }

        public Builder requestTimeout(Duration timeout) {
            this.requestTimeout = timeout;
            return this;
        }

        public Builder pickerStrategy(io.github.zelinw.mininacos.api.PickerStrategy strategy) {
            this.pickerStrategy = strategy;
            return this;
        }

        /** 直接给定 SSLContext（高级用法）；与 {@link #trustCaPem(Path)} 二选一，后者覆盖。 */
        public Builder sslContext(SSLContext sslContext) {
            this.sslContext = sslContext;
            return this;
        }

        /**
         * 从 PEM 证书文件构建信任库并启用 TLS（对应 Go SDK 加载 {DataDir}/dev-cert.pem
         * 入 RootCAs 的用法）。服务端 --tls dev 的自签证书可直接传入。
         */
        public Builder trustCaPem(Path pem) {
            return sslContext(sslContextFromPem(pem));
        }

        /** 快照目录；非空即开启本地容灾（目录不存在会创建）。 */
        public Builder failoverCacheDir(Path dir) {
            this.failoverCacheDir = dir;
            return this;
        }

        public ClientConfig build() {
            return new ClientConfig(this);
        }
    }

    /** PEM CA 证书 → 信任全部服务端证书的 SSLContext。 */
    static SSLContext sslContextFromPem(Path pem) {
        try (InputStream in = Files.newInputStream(pem)) {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            int i = 0;
            for (Certificate cert : cf.generateCertificates(in)) {
                ks.setCertificateEntry("ca-" + i++, cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            SSLContext ctx = SSLContext.getInstance("TLS");
            ctx.init(new KeyManager[0], new TrustManager[]{tmf.getTrustManagers()[0]}, new SecureRandom());
            return ctx;
        } catch (Exception e) {
            throw new MiniNacosException("load trust CA " + pem + ": " + e.getMessage(), e);
        }
    }
}
