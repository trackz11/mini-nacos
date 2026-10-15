package io.github.zelinw.mininacos.api;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/** 一条配置，与服务端 GET /v1/cs/config 响应同形。不可变值对象。 */
public final class Config {

    public final String namespace;
    public final String group;
    public final String dataId;
    public final String content;
    public final String digest;
    /** 内容格式（properties/yaml/json…），由服务端维护。 */
    public final String format;

    @JsonCreator
    public Config(
            @JsonProperty("namespace") String namespace,
            @JsonProperty("group") String group,
            @JsonProperty("dataId") String dataId,
            @JsonProperty("content") String content,
            @JsonProperty("digest") String digest,
            @JsonProperty("format") String format) {
        this.namespace = namespace;
        this.group = group;
        this.dataId = dataId;
        this.content = content;
        this.digest = digest;
        this.format = format;
    }

    @Override
    public String toString() {
        return "Config{" + namespace + ',' + group + ',' + dataId + ", digest=" + digest + '}';
    }
}
