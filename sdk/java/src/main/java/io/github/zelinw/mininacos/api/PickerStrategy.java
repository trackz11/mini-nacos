package io.github.zelinw.mininacos.api;

/** Picker 的负载均衡策略（对应 Go SDK PickerStrategy）。 */
public enum PickerStrategy {
    /** 平滑加权轮询（默认，nginx 风格 smooth WRR）。 */
    SMOOTH_WRR,
    /** 加权随机。 */
    RANDOM
}
