package io.github.zelinw.mininacos.session;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/** 快照中的一条配置（最后已知内容）。不可变值对象。 */
public final class CachedConfig {

    public final String namespace;
    public final String group;
    public final String dataId;
    public final String digest;
    public final String content;

    @JsonCreator
    public CachedConfig(
            @JsonProperty("namespace") String namespace,
            @JsonProperty("group") String group,
            @JsonProperty("dataId") String dataId,
            @JsonProperty("digest") String digest,
            @JsonProperty("content") String content) {
        this.namespace = namespace;
        this.group = group;
        this.dataId = dataId;
        this.digest = digest;
        this.content = content;
    }
}
