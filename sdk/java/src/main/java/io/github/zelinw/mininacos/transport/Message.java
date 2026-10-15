package io.github.zelinw.mininacos.transport;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

/**
 * WS 帧信封：与服务端 /ws 网关完全一致（design-m2 §6.1 帧协议表）。
 * 不可变值对象：type 区分帧类型，seq 用于请求/ack 配对，data 为原样负载。
 */
public final class Message {

    public final String type;
    public final long seq;
    /** 帧负载；可为 null 的场景不存在（协议要求 data 字段），但容忍缺失。 */
    public final JsonNode data;

    @JsonCreator
    public Message(
            @JsonProperty("type") String type,
            @JsonProperty("seq") long seq,
            @JsonProperty("data") JsonNode data) {
        this.type = type;
        this.seq = seq;
        this.data = data;
    }

    @Override
    public String toString() {
        return "Message{type=" + type + ", seq=" + seq + ", data=" + data + "}";
    }
}
