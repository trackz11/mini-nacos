package mininacos

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// pickFailCooldown ReportFailure 后实例被临时摘除的时长（§8.3 参数表）。
const pickFailCooldown = 10 * time.Second

// Picker 服务实例选择器：实例列表随推送整体更新，Pick 按策略选择。
type Picker struct {
	mu       sync.Mutex
	strategy PickerStrategy
	insts    []Instance
	current  map[string]float64   // smooth WRR 的 current_weight，按 "ip:port"
	failed   map[string]time.Time // 失败冷却，key "ip:port" → 解禁时刻
}

// newPicker 构造空列表选择器。
func newPicker(s PickerStrategy) *Picker {
	return &Picker{
		strategy: s,
		current:  make(map[string]float64),
		failed:   make(map[string]time.Time),
	}
}

// instanceKey 实例在 Picker 内部状态表中的键。
func instanceKey(i Instance) string {
	return fmt.Sprintf("%s:%d", i.IP, i.Port)
}

// replace 用最新推送整体替换实例列表；仍在列表内的实例保留 WRR 状态。
func (p *Picker) replace(insts []Instance) {
	p.mu.Lock()
	defer p.mu.Unlock()
	list := make([]Instance, len(insts))
	copy(list, insts)
	p.insts = list
	alive := make(map[string]bool, len(list))
	for _, i := range list {
		alive[instanceKey(i)] = true
	}
	for k := range p.current {
		if !alive[k] {
			delete(p.current, k)
		}
	}
}

// Pick 返回一个实例；无可用实例时 ok=false。
func (p *Picker) Pick() (Instance, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	cand := p.eligibleLocked()
	if len(cand) == 0 {
		return Instance{}, false
	}
	if p.strategy == PickerRandom {
		return cand[pickWeightedRandom(cand)], true
	}
	return cand[pickSmoothWRR(cand, p.current)], true
}

// Instances 返回当前实例列表快照（拷贝）。
func (p *Picker) Instances() []Instance {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]Instance, len(p.insts))
	copy(out, p.insts)
	return out
}

// ReportFailure 标记实例失败：pickFailCooldown 内不参与 Pick。
func (p *Picker) ReportFailure(inst Instance) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failed[instanceKey(inst)] = time.Now().Add(pickFailCooldown)
}

// eligibleLocked 过滤出可参与选择的实例：健康、weight>0、不在失败冷却期。
// 调用方须持有 p.mu。
func (p *Picker) eligibleLocked() []Instance {
	now := time.Now()
	out := make([]Instance, 0, len(p.insts))
	for _, i := range p.insts {
		if !i.Healthy || i.Weight <= 0 {
			continue
		}
		if until, bad := p.failed[instanceKey(i)]; bad && now.Before(until) {
			continue
		}
		out = append(out, i)
	}
	return out
}

// pickSmoothWRR nginx 风格平滑加权轮询：每个实例 current += weight，
// 选 current 最大者后其 current -= 总权重；返回下标。
func pickSmoothWRR(cand []Instance, current map[string]float64) int {
	total := 0.0
	best := 0
	for i, inst := range cand {
		ki := instanceKey(inst)
		current[ki] += inst.Weight
		total += inst.Weight
		if current[ki] > current[instanceKey(cand[best])] {
			best = i
		}
	}
	current[instanceKey(cand[best])] -= total
	return best
}

// pickWeightedRandom 按权重随机选择，返回下标。
func pickWeightedRandom(cand []Instance) int {
	total := 0.0
	for _, i := range cand {
		total += i.Weight
	}
	r := rand.Float64() * total
	acc := 0.0
	for i, inst := range cand {
		acc += inst.Weight
		if r < acc {
			return i
		}
	}
	return len(cand) - 1
}
