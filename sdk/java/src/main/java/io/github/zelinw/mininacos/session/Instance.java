package io.github.zelinw.mininacos.session;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Map;

/**
 * 服务实例，与服务端 REST /v1/ns/instance/list 的实例 DTO 完全同形（design-m2 §6.1）。
 * 不可变值对象。
 */
public final class Instance {

    public final String ip;
    public final int port;
    public final double weight;
    public final boolean healthy;
    public final Map<String, String> metadata;
    public final Instant registeredAt;

    @JsonCreator
    public Instance(
            @JsonProperty("ip") String ip,
            @JsonProperty("port") int port,
            @JsonProperty("weight") double weight,
            @JsonProperty("healthy") boolean healthy,
            @JsonProperty("metadata") Map<String, String> metadata,
            @JsonProperty("registeredAt") Instant registeredAt) {
        this.ip = ip;
        this.port = port;
        this.weight = weight;
        this.healthy = healthy;
        this.metadata = metadata == null ? Map.of() : Map.copyOf(metadata);
        this.registeredAt = registeredAt;
    }

    /** 实例在 Picker 内部状态表中的键："ip:port"。 */
    public String key() {
        return ip + ":" + port;
    }

    @Override
    public String toString() {
        return "Instance{" + key() + ", weight=" + weight + ", healthy=" + healthy + '}';
    }
}
