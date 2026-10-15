package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.session.Instance;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Picker 的候选过滤、smooth WRR 序列、失败冷却与加权随机。 */
class PickerTest {

    private static Instance inst(String ip, int port, double weight, boolean healthy) {
        return new Instance(ip, port, weight, healthy, Map.of(), null);
    }

    /** 权重 5:1:1 的 nginx 风格 smooth WRR 序列，按 Go pickSmoothWRR 手推：
     * total=7，每拍各实例 current+=weight、选 current 最大者再 -=7（并列取靠前者）：
     * 拍1: (5,1,1)→a，a 减 7 → (-2,1,1)
     * 拍2: (3,2,2)→a → (-4,2,2)
     * 拍3: (1,3,3)→b（b 先过 3，c 后到 3 不严格大于）→ (1,-4,3)
     * 拍4: (6,-3,4)→a → (-1,-3,4)
     * 拍5: (4,-2,5)→c → (4,-2,-2)
     * 拍6: (9,-1,-1)→a → (2,-1,-1)
     * 拍7: (7,0,0)→a → (0,0,0)（回到初始态，周期为 7） */
    @Test
    void smoothWrrFollowsHandDerivedNginxSequence() {
        Picker p = new Picker(PickerStrategy.SMOOTH_WRR);
        p.replace(List.of(
                inst("10.0.0.1", 8001, 5, true),
                inst("10.0.0.2", 8002, 1, true),
                inst("10.0.0.3", 8003, 1, true)));
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.2");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.3");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
    }

    /** replace 摘除实例后，存活实例的 current_weight 保留、序列无缝延续。
     * 前三拍沿用 5:1:1 推导到 (a=1, b=-4, c=3)；replace 成 [a=5, c=1]（total 变 6）：
     * 拍4: (1+5, 3+1)=(6,4)→a → (0,3)
     * 拍5: (5,4)→a → (-1,5)
     * 拍6: (4,6)→c。
     * 若 replace 重置了状态，前 3 拍应为 (5,1)→a、(4,2)→a、(3,3)→a——第 3 拍是 a 而非 c。 */
    @Test
    void replaceKeepsCurrentWeightOfSurvivingInstances() {
        Picker p = new Picker(PickerStrategy.SMOOTH_WRR);
        p.replace(List.of(
                inst("10.0.0.1", 8001, 5, true),
                inst("10.0.0.2", 8002, 1, true),
                inst("10.0.0.3", 8003, 1, true)));
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.2");

        p.replace(List.of(
                inst("10.0.0.1", 8001, 5, true),
                inst("10.0.0.3", 8003, 1, true))); // 摘除 b

        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.3"); // a、c 的 current（1、3）延续才有此序列
    }

    /** reportFailure 后实例进入 10s 冷却期，pick 只会选中其余实例。 */
    @Test
    void reportFailureExcludesInstanceDuringCooldown() {
        Picker p = new Picker(PickerStrategy.SMOOTH_WRR);
        Instance a = inst("10.0.0.1", 8001, 1, true);
        Instance b = inst("10.0.0.2", 8002, 1, true);
        p.replace(List.of(a, b));
        assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.1");

        p.reportFailure(a);
        for (int i = 0; i < 20; i++) {
            assertThat(p.pick().orElseThrow().ip).isEqualTo("10.0.0.2");
        }
        // 冷却期为 10s：测试不真等过期，仅校验时长常量语义存在
        assertThat(Picker.REPORT_FAILURE_COOLDOWN).hasSeconds(10);
    }

    /** 全部实例不可用（不健康 / weight=0 / 冷却中 / 空列表）时 pick 返回 empty。 */
    @Test
    void pickReturnsEmptyWhenNoCandidateEligible() {
        Picker p = new Picker(PickerStrategy.RANDOM);
        assertThat(p.pick()).isEmpty(); // 空列表

        p.replace(List.of(inst("10.0.0.1", 8001, 5, false))); // 不健康
        assertThat(p.pick()).isEmpty();

        p.replace(List.of(inst("10.0.0.1", 8001, 0, true))); // weight=0
        assertThat(p.pick()).isEmpty();

        Instance only = inst("10.0.0.2", 8002, 1, true);
        p.replace(List.of(only));
        p.reportFailure(only); // 唯一实例进入冷却
        assertThat(p.pick()).isEmpty();
    }

    /** RANDOM 策略 200 次 pick 全部落在候选集合内。 */
    @Test
    void weightedRandomAlwaysPicksWithinCandidates() {
        Picker p = new Picker(PickerStrategy.RANDOM);
        p.replace(List.of(
                inst("10.0.0.1", 8001, 2, true),
                inst("10.0.0.2", 8002, 1, true),
                inst("10.0.0.3", 8003, 1, true)));
        Set<String> allowed = Set.of("10.0.0.1", "10.0.0.2", "10.0.0.3");
        List<String> picked = new ArrayList<>();
        for (int i = 0; i < 200; i++) {
            picked.add(p.pick().orElseThrow().ip);
        }
        assertThat(new HashSet<>(picked)).isEqualTo(allowed); // 全部在候选内
        assertThat(picked).hasSize(200);
    }
}
