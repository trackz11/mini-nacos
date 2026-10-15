package io.github.zelinw.mininacos.spring;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.api.PickerStrategy;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

/**
 * Spring Boot 配置项（prefix {@code mininacos}），字段与 ClientConfig 一一对应。
 * 属性清单见 design-m9 §8。
 */
@ConfigurationProperties(prefix = "mininacos")
public class MiniNacosProperties {

    /** 服务地址 host:port（必填）。 */
    private String serverAddr;

    private String namespace = ClientConfig.DEFAULT_NAMESPACE;

    private String token = "";

    private List<String> backupServers = List.of();

    private Duration heartbeatInterval = ClientConfig.DEFAULT_HEARTBEAT_INTERVAL;

    private Duration backoffMin = ClientConfig.DEFAULT_BACKOFF_MIN;

    private Duration backoffMax = ClientConfig.DEFAULT_BACKOFF_MAX;

    private Duration pingInterval = ClientConfig.DEFAULT_PING_INTERVAL;

    private Duration requestTimeout = ClientConfig.DEFAULT_REQUEST_TIMEOUT;

    private PickerStrategy pickerStrategy = PickerStrategy.SMOOTH_WRR;

    /** PEM CA 证书路径（服务端 --tls dev 的自签证书可直接传入）；设置即启用 TLS。 */
    private Path trustCaPem;

    /** 快照目录；设置即开启本地容灾。 */
    private Path failoverCacheDir;

    public ClientConfig toConfig() {
        if (serverAddr == null || serverAddr.isBlank()) {
            throw new IllegalStateException("mininacos.server-addr is required");
        }
        ClientConfig.Builder b = ClientConfig.builder()
                .serverAddr(serverAddr)
                .namespace(namespace)
                .token(token)
                .heartbeatInterval(heartbeatInterval)
                .backoff(backoffMin, backoffMax)
                .pingInterval(pingInterval)
                .requestTimeout(requestTimeout)
                .pickerStrategy(pickerStrategy);
        if (backupServers != null && !backupServers.isEmpty()) {
            b.backupServers(backupServers.toArray(String[]::new));
        }
        if (trustCaPem != null) {
            b.trustCaPem(trustCaPem);
        }
        if (failoverCacheDir != null) {
            b.failoverCacheDir(failoverCacheDir);
        }
        return b.build();
    }

    public String getServerAddr() {
        return serverAddr;
    }

    public void setServerAddr(String serverAddr) {
        this.serverAddr = serverAddr;
    }

    public String getNamespace() {
        return namespace;
    }

    public void setNamespace(String namespace) {
        this.namespace = namespace;
    }

    public String getToken() {
        return token;
    }

    public void setToken(String token) {
        this.token = token;
    }

    public List<String> getBackupServers() {
        return backupServers;
    }

    public void setBackupServers(List<String> backupServers) {
        this.backupServers = backupServers;
    }

    public Duration getHeartbeatInterval() {
        return heartbeatInterval;
    }

    public void setHeartbeatInterval(Duration heartbeatInterval) {
        this.heartbeatInterval = heartbeatInterval;
    }

    public Duration getBackoffMin() {
        return backoffMin;
    }

    public void setBackoffMin(Duration backoffMin) {
        this.backoffMin = backoffMin;
    }

    public Duration getBackoffMax() {
        return backoffMax;
    }

    public void setBackoffMax(Duration backoffMax) {
        this.backoffMax = backoffMax;
    }

    public Duration getPingInterval() {
        return pingInterval;
    }

    public void setPingInterval(Duration pingInterval) {
        this.pingInterval = pingInterval;
    }

    public Duration getRequestTimeout() {
        return requestTimeout;
    }

    public void setRequestTimeout(Duration requestTimeout) {
        this.requestTimeout = requestTimeout;
    }

    public PickerStrategy getPickerStrategy() {
        return pickerStrategy;
    }

    public void setPickerStrategy(PickerStrategy pickerStrategy) {
        this.pickerStrategy = pickerStrategy;
    }

    public Path getTrustCaPem() {
        return trustCaPem;
    }

    public void setTrustCaPem(Path trustCaPem) {
        this.trustCaPem = trustCaPem;
    }

    public Path getFailoverCacheDir() {
        return failoverCacheDir;
    }

    public void setFailoverCacheDir(Path failoverCacheDir) {
        this.failoverCacheDir = failoverCacheDir;
    }
}
