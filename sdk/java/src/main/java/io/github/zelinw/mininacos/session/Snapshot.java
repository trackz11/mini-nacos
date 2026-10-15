package io.github.zelinw.mininacos.session;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.List;

/** 本地容灾快照（最后已知值）。不可变值对象。 */
public final class Snapshot {

    public final Instant savedAt;
    public final List<CachedConfig> configs;
    public final List<CachedService> services;

    @JsonCreator
    public Snapshot(
            @JsonProperty("savedAt") Instant savedAt,
            @JsonProperty("configs") List<CachedConfig> configs,
            @JsonProperty("services") List<CachedService> services) {
        this.savedAt = savedAt;
        this.configs = configs == null ? List.of() : List.copyOf(configs);
        this.services = services == null ? List.of() : List.copyOf(services);
    }

    public static Snapshot empty() {
        return new Snapshot(Instant.EPOCH, List.of(), List.of());
    }
}
