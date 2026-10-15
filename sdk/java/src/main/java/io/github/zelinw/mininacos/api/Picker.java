package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.session.Instance;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.ReentrantLock;

/**
 * 服务实例选择器：实例列表随推送整体更新，pick 按策略选择。
 * 语义规格完全对齐 Go SDK sdk/mininacos/picker.go：
 *
 * <ul>
 *   <li>候选过滤：healthy 且 weight&gt;0 且不在失败冷却期（{@link #REPORT_FAILURE_COOLDOWN}）；</li>
 *   <li>SMOOTH_WRR：nginx 风格平滑加权轮询（每个实例 current += weight，选 current
 *       最大者后其 current -= 总权重）；replace 整体替换列表时仍在列表内的实例保留
 *       current 状态；</li>
 *   <li>RANDOM：按权重随机；</li>
 *   <li>无可用实例时 {@link #pick()} 返回 empty。</li>
 * </ul>
 */
public final class Picker {

    /** reportFailure 后实例被临时摘除的时长（design-m2 §8.3 参数表）。 */
    public static final Duration REPORT_FAILURE_COOLDOWN = Duration.ofSeconds(10);

    private final PickerStrategy strategy;
    private final ReentrantLock mu = new ReentrantLock();
    /** 最近一次推送的实例列表。 */
    private List<Instance> insts = List.of();
    /** smooth WRR 的 current_weight，按 {@link Instance#key()}（"ip:port"）。 */
    private final Map<String, Double> currentWeight = new HashMap<>();
    /** 失败冷却：key → 解禁时刻。 */
    private final Map<String, Instant> failedUntil = new HashMap<>();

    /** 包内构造：由 DefaultNamingService 创建。 */
    Picker(PickerStrategy strategy) {
        this.strategy = strategy;
    }

    /** 选择一个实例；无可用实例返回 empty。 */
    public Optional<Instance> pick() {
        mu.lock();
        try {
            List<Instance> cand = eligibleLocked();
            if (cand.isEmpty()) {
                return Optional.empty();
            }
            Instance chosen = strategy == PickerStrategy.RANDOM
                    ? cand.get(pickWeightedRandom(cand))
                    : cand.get(pickSmoothWRR(cand));
            return Optional.of(chosen);
        } finally {
            mu.unlock();
        }
    }

    /** 标记实例失败：冷却期内不参与 pick。 */
    public void reportFailure(Instance instance) {
        mu.lock();
        try {
            failedUntil.put(instance.key(), Instant.now().plus(REPORT_FAILURE_COOLDOWN));
        } finally {
            mu.unlock();
        }
    }

    /** 当前实例列表快照（最近一次推送；拷贝，修改不影响内部状态）。 */
    public List<Instance> instances() {
        mu.lock();
        try {
            return List.copyOf(insts);
        } finally {
            mu.unlock();
        }
    }

    /** 包内：用最新推送整体替换实例列表（保留存活实例的 WRR 状态）。 */
    void replace(List<Instance> instances) {
        mu.lock();
        try {
            insts = new ArrayList<>(instances);
            Set<String> alive = new HashSet<>(insts.size() * 2);
            for (Instance i : insts) {
                alive.add(i.key());
            }
            currentWeight.keySet().retainAll(alive);
        } finally {
            mu.unlock();
        }
    }

    /**
     * 过滤出可参与选择的实例：健康、weight&gt;0、不在失败冷却期。
     * 调用方须持有 {@link #mu}（Go eligibleLocked）。
     */
    private List<Instance> eligibleLocked() {
        Instant now = Instant.now();
        List<Instance> out = new ArrayList<>(insts.size());
        for (Instance i : insts) {
            if (!i.healthy || i.weight <= 0) {
                continue;
            }
            Instant until = failedUntil.get(i.key());
            if (until != null && now.isBefore(until)) {
                continue;
            }
            out.add(i);
        }
        return out;
    }

    /**
     * nginx 风格平滑加权轮询（Go pickSmoothWRR 逐行对应）：每个实例 current += weight，
     * 选 current 最大者后其 current -= 总权重；返回下标。
     * 注意保留 Go 的精确语义：best 初始化为 0 下标，循环内与"cand[best] 的当前值"做
     * 严格大于比较（i==best 时自己大于自己不成立，并列时保留下标较小者）。
     */
    private int pickSmoothWRR(List<Instance> cand) {
        double total = 0;
        int best = 0;
        for (int i = 0; i < cand.size(); i++) {
            Instance inst = cand.get(i);
            double cur = currentWeight.merge(inst.key(), inst.weight, Double::sum);
            total += inst.weight;
            if (cur > currentWeight.getOrDefault(cand.get(best).key(), 0.0)) {
                best = i;
            }
        }
        currentWeight.merge(cand.get(best).key(), -total, Double::sum);
        return best;
    }

    /** 按权重随机选择，返回下标（Go pickWeightedRandom）。 */
    private static int pickWeightedRandom(List<Instance> cand) {
        double total = 0;
        for (Instance i : cand) {
            total += i.weight;
        }
        double r = ThreadLocalRandom.current().nextDouble() * total;
        double acc = 0;
        for (int i = 0; i < cand.size(); i++) {
            acc += cand.get(i).weight;
            if (r < acc) {
                return i;
            }
        }
        return cand.size() - 1;
    }
}
