package io.github.zelinw.mininacos.session;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/** 快照中的一个服务（最后已知实例列表，含健康位）。不可变值对象。 */
public final class CachedService {

    public final String namespace;
    public final String serviceName;
    public final List<Instance> instances;

    @JsonCreator
    public CachedService(
            @JsonProperty("namespace") String namespace,
            @JsonProperty("serviceName") String serviceName,
            @JsonProperty("instances") List<Instance> instances) {
        this.namespace = namespace;
        this.serviceName = serviceName;
        this.instances = instances == null ? List.of() : List.copyOf(instances);
    }
}
