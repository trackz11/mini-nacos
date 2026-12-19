package naming

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/trackz11/mini-nacos/internal/consensus"
)

// serviceMeta 服务元信息：随首个实例注册自动创建，最后一个实例移除时删除。
type serviceMeta struct {
	Namespace, Name string
	keys            map[string]struct{} // 该服务下的实例 key（InstanceKey.String()）
}

func serviceKey(ns, name string) string { return ns + "#" + name }

// applyEffect 是 registry.apply 的结果，供 Service 决定 lease 副作用与事件发布；
// Instances 是发布事件用的全量快照（按 Key 排序），服务已空时为空切片。
type applyEffect struct {
	Key        InstanceKey
	Namespace  string
	Service    string
	Added      bool // Register 落地 → lease.Reset（持久实例除外，M6）
	Persistent bool // Register 落地的实例为持久实例 → 不建租约（design-m6 §2.1）
	Removed    bool // Deregister/Evict 删除了实例 → lease.Remove
	Changed    bool // 状态真实变化 → 发布 ChangeEvent
	Instances  []*Instance
}

// registry 内存注册表。一切变更只能经 apply（幂等，§7.2 矩阵），
// 唯一调用方是一致性层，天然串行；查询走读锁。
type registry struct {
	mu           sync.RWMutex
	services     map[string]*serviceMeta
	serviceInfos map[string]*ServiceInfo // M6：服务级信息，key = "ns#svc"（服务消失后保留，配置不丢）
	instances    map[string]*Instance    // key = InstanceKey.String()
	replaying    atomic.Bool
}

func newRegistry() *registry {
	return &registry{
		services:     map[string]*serviceMeta{},
		serviceInfos: map[string]*ServiceInfo{},
		instances:    map[string]*Instance{},
	}
}

// BeginReplay/EndReplay 由一致性层在重放期间调用：副作用照常执行，事件被抑制。
func (r *registry) BeginReplay() { r.replaying.Store(true) }
func (r *registry) EndReplay()   { r.replaying.Store(false) }

func (r *registry) isReplaying() bool { return r.replaying.Load() }

// apply 解码并按 §7.2 幂等矩阵执行命令；未知命令类型返回错误。
func (r *registry) apply(cmd consensus.Command) (applyEffect, error) {
	switch cmd.Type {
	case consensus.CmdRegister:
		var p RegisterPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return applyEffect{}, err
		}
		return r.applyRegister(p), nil
	case consensus.CmdDeregister:
		var p DeregisterPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return applyEffect{}, err
		}
		return r.applyRemove(p.Key), nil
	case consensus.CmdEvict:
		var p EvictPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return applyEffect{}, err
		}
		return r.applyEvict(p), nil
	case consensus.CmdMarkUnhealthy:
		var p HealthPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return applyEffect{}, err
		}
		return r.applyHealth(p.Key, false), nil
	case consensus.CmdMarkHealthy:
		var p HealthPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return applyEffect{}, err
		}
		return r.applyHealth(p.Key, true), nil
	case consensus.CmdUpdateService:
		var p UpdateServicePayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return applyEffect{}, err
		}
		return r.applyUpdateService(p), nil
	case consensus.CmdUpdateInstanceWeight:
		var p UpdateWeightPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return applyEffect{}, err
		}
		return r.applyUpdateWeight(p), nil
	default:
		return applyEffect{}, fmt.Errorf("naming: unknown command type %q", cmd.Type)
	}
}

func (r *registry) applyRegister(p RegisterPayload) applyEffect {
	inst := p.Instance
	inst.Healthy = true // 矩阵：Register 对三种初态一律回到健康态
	key := InstanceKey{inst.Namespace, inst.ServiceName, inst.IP, inst.Port}
	r.mu.Lock()
	sk := serviceKey(inst.Namespace, inst.ServiceName)
	svc, ok := r.services[sk]
	if !ok {
		svc = &serviceMeta{Namespace: inst.Namespace, Name: inst.ServiceName, keys: map[string]struct{}{}}
		r.services[sk] = svc
	}
	svc.keys[key.String()] = struct{}{}
	r.ensureInfoLocked(inst.Namespace, inst.ServiceName) // M6：首次注册隐式创建服务信息（幂等）
	r.instances[key.String()] = &inst
	snap := r.snapshotLocked(inst.Namespace, inst.ServiceName, false)
	r.mu.Unlock()
	return applyEffect{
		Key: key, Namespace: inst.Namespace, Service: inst.ServiceName,
		Added: true, Changed: true, Persistent: inst.Persistent, Instances: snap,
	}
}

// ensureInfoLocked 补零值服务信息记录（持锁调用）：已存在则保留现值（幂等），
// 用户设置过的 protectThreshold/metadata 不被隐式创建覆盖。
func (r *registry) ensureInfoLocked(ns, name string) {
	sk := serviceKey(ns, name)
	if _, ok := r.serviceInfos[sk]; !ok {
		r.serviceInfos[sk] = &ServiceInfo{Namespace: ns, ServiceName: name}
	}
}

// applyEvict TTL 摘除入口：持久实例只被主动注销，落到 Evict 一律 no-op（design-m6 §2.1）。
func (r *registry) applyEvict(p EvictPayload) applyEffect {
	if inst, ok := r.get(p.Key); ok && inst.Persistent {
		return applyEffect{Key: p.Key, Namespace: p.Key.Namespace, Service: p.Key.ServiceName, Instances: []*Instance{}}
	}
	return r.applyRemove(p.Key)
}

// applyUpdateService 服务信息 upsert（幂等）：不存在→插入；threshold 与 metadata
// 全同→no-op；否则覆盖。服务信息变化不影响实例列表，恒不发事件（Changed 恒 false）。
func (r *registry) applyUpdateService(p UpdateServicePayload) applyEffect {
	info := p.Info
	r.mu.Lock()
	sk := serviceKey(info.Namespace, info.ServiceName)
	if cur, ok := r.serviceInfos[sk]; ok &&
		cur.ProtectThreshold == info.ProtectThreshold && sameMetadata(cur.Metadata, info.Metadata) {
		r.mu.Unlock()
		return applyEffect{}
	}
	info.Metadata = copyMetadata(info.Metadata) // 存内部指针前深拷贝，外部修改不污染注册表
	r.serviceInfos[sk] = &info
	r.mu.Unlock()
	return applyEffect{}
}

// applyUpdateWeight 权重热调（幂等）：实例存在且权重真实变化才生效，
// 按既有 Changed 语义发事件（订阅端 WRR 立即更新）；不存在为 no-op。
func (r *registry) applyUpdateWeight(p UpdateWeightPayload) applyEffect {
	eff := applyEffect{Key: p.Key, Namespace: p.Key.Namespace, Service: p.Key.ServiceName}
	r.mu.Lock()
	if inst, ok := r.instances[p.Key.String()]; ok && inst.Weight != p.Weight {
		inst.Weight = p.Weight
		eff.Changed = true
		eff.Instances = r.snapshotLocked(p.Key.Namespace, p.Key.ServiceName, false)
	}
	r.mu.Unlock()
	return eff
}

// applyRemove 处理 Deregister 与 Evict：两者对注册表的效果一致（存在则删除）。
func (r *registry) applyRemove(key InstanceKey) applyEffect {
	eff := applyEffect{Key: key, Namespace: key.Namespace, Service: key.ServiceName, Instances: []*Instance{}}
	r.mu.Lock()
	ks := key.String()
	if _, exists := r.instances[ks]; exists {
		delete(r.instances, ks)
		sk := serviceKey(key.Namespace, key.ServiceName)
		if svc, ok := r.services[sk]; ok {
			delete(svc.keys, ks)
			if len(svc.keys) == 0 {
				delete(r.services, sk)
			}
		}
		eff.Removed = true
		eff.Changed = true
		eff.Instances = r.snapshotLocked(key.Namespace, key.ServiceName, false)
	}
	r.mu.Unlock()
	return eff
}

// applyHealth 只在状态真实翻转时生效（幂等：重复 Mark 同方向为 no-op）。
func (r *registry) applyHealth(key InstanceKey, healthy bool) applyEffect {
	eff := applyEffect{Key: key, Namespace: key.Namespace, Service: key.ServiceName}
	r.mu.Lock()
	if inst, ok := r.instances[key.String()]; ok && inst.Healthy != healthy {
		inst.Healthy = healthy
		eff.Changed = true
		eff.Instances = r.snapshotLocked(key.Namespace, key.ServiceName, false)
	}
	r.mu.Unlock()
	return eff
}

// get 返回实例拷贝；不存在时 ok=false。
func (r *registry) get(key InstanceKey) (Instance, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	inst, ok := r.instances[key.String()]
	if !ok {
		return Instance{}, false
	}
	return *copyInstance(inst), true
}

// instanceKeys 返回全部实例 key（接管宽限与快照导出用）。
func (r *registry) instanceKeys() []InstanceKey {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]InstanceKey, 0, len(r.instances))
	ks := make([]string, 0, len(r.instances))
	for k := range r.instances {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	for _, k := range ks {
		out = append(out, parseKey(k))
	}
	return out
}

// allInstances 返回按 Key 排序的全量实例拷贝（快照导出用）。
func (r *registry) allInstances() []*Instance {
	r.mu.RLock()
	out := make([]*Instance, 0, len(r.instances))
	for _, in := range r.instances {
		out = append(out, copyInstance(in))
	}
	r.mu.RUnlock()
	sortInstances(out)
	return out
}

// serviceInfo 返回服务级信息拷贝：有记录回记录；无记录但有实例回零值默认；
// 两者皆无 → false（design-m6 §1.1）。
func (r *registry) serviceInfo(ns, svc string) (ServiceInfo, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if info, ok := r.serviceInfos[serviceKey(ns, svc)]; ok {
		c := *info
		c.Metadata = copyMetadata(info.Metadata)
		return c, true
	}
	if meta, ok := r.services[serviceKey(ns, svc)]; ok && len(meta.keys) > 0 {
		return ServiceInfo{Namespace: ns, ServiceName: svc}, true
	}
	return ServiceInfo{}, false
}

// persistentInstances 返回按 Key 排序的全部持久实例拷贝（探测器巡检输入，design-m6 §2.2）。
func (r *registry) persistentInstances() []*Instance {
	r.mu.RLock()
	out := make([]*Instance, 0, len(r.instances))
	for _, in := range r.instances {
		if in.Persistent {
			out = append(out, copyInstance(in))
		}
	}
	r.mu.RUnlock()
	sortInstances(out)
	return out
}

// sortedServiceInfos 返回按 ns#svc 升序的服务信息拷贝（v2 快照导出用）。
func (r *registry) sortedServiceInfos() []ServiceInfo {
	r.mu.RLock()
	out := make([]ServiceInfo, 0, len(r.serviceInfos))
	for _, info := range r.serviceInfos {
		c := *info
		c.Metadata = copyMetadata(info.Metadata)
		out = append(out, c)
	}
	r.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return serviceKey(out[i].Namespace, out[i].ServiceName) < serviceKey(out[j].Namespace, out[j].ServiceName)
	})
	return out
}

// restoreFrom 快照恢复：清空后按实例列表 + 服务信息重建（服务元数据随实例派生；
// 服务信息先补零值默认、再覆盖快照里的显式记录；不发事件）。
func (r *registry) restoreFrom(insts []*Instance, infos []ServiceInfo) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.services = map[string]*serviceMeta{}
	r.serviceInfos = map[string]*ServiceInfo{}
	r.instances = map[string]*Instance{}
	for _, in := range insts {
		c := copyInstance(in)
		key := c.key()
		sk := serviceKey(c.Namespace, c.ServiceName)
		svc, ok := r.services[sk]
		if !ok {
			svc = &serviceMeta{Namespace: c.Namespace, Name: c.ServiceName, keys: map[string]struct{}{}}
			r.services[sk] = svc
		}
		svc.keys[key.String()] = struct{}{}
		r.ensureInfoLocked(c.Namespace, c.ServiceName)
		r.instances[key.String()] = c
	}
	for i := range infos { // 显式记录覆盖默认值（M6 v2 快照）
		c := infos[i]
		c.Metadata = copyMetadata(c.Metadata)
		r.serviceInfos[serviceKey(c.Namespace, c.ServiceName)] = &c
	}
}

// parseKey 还原 "ns#svc#ip#port"（接管宽限遍历用）。
func parseKey(s string) InstanceKey {
	parts := strings.SplitN(s, "#", 4)
	if len(parts) != 4 {
		return InstanceKey{}
	}
	port, _ := strconv.Atoi(parts[3])
	return InstanceKey{Namespace: parts[0], ServiceName: parts[1], IP: parts[2], Port: port}
}

// snapshotInstances 返回按 Key 排序的全量拷贝；服务不存在时返回 ErrServiceNotFound。
// healthyOnly=true 时先算 protectThreshold 防雪崩（design-m6 §1.2）：健康占比
// （按全量 count）低于阈值则忽略过滤返回全部——宁可分流量到不健康实例也不让上游拿空。
func (r *registry) snapshotInstances(ns, svc string, healthyOnly bool) ([]*Instance, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	meta, ok := r.services[serviceKey(ns, svc)]
	if !ok {
		return nil, ErrServiceNotFound
	}
	if healthyOnly {
		if info := r.serviceInfos[serviceKey(ns, svc)]; info != nil && info.ProtectThreshold > 0 && len(meta.keys) > 0 {
			healthy := 0
			for ks := range meta.keys {
				if in := r.instances[ks]; in != nil && in.Healthy {
					healthy++
				}
			}
			if float64(healthy)/float64(len(meta.keys)) < info.ProtectThreshold {
				healthyOnly = false
			}
		}
	}
	out := make([]*Instance, 0, len(meta.keys))
	for ks := range meta.keys {
		inst := r.instances[ks]
		if healthyOnly && !inst.Healthy {
			continue
		}
		out = append(out, copyInstance(inst))
	}
	sortInstances(out)
	return out, nil
}

// listServices 返回排序后的服务名分页（offset 越界返回空切片；limit<=0 表示不限制）。
func (r *registry) listServices(ns string, offset, limit int) ([]string, int) {
	r.mu.RLock()
	names := make([]string, 0, len(r.services))
	for _, svc := range r.services {
		if svc.Namespace == ns {
			names = append(names, svc.Name)
		}
	}
	r.mu.RUnlock()
	sort.Strings(names)
	total := len(names)
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return []string{}, total
	}
	end := total
	if limit > 0 && offset+limit < total {
		end = offset + limit
	}
	return names[offset:end], total
}

// snapshotLocked 必须在持写锁或读锁时调用；返回排序后的实例拷贝。
func (r *registry) snapshotLocked(ns, svc string, healthyOnly bool) []*Instance {
	meta, ok := r.services[serviceKey(ns, svc)]
	if !ok {
		return []*Instance{}
	}
	out := make([]*Instance, 0, len(meta.keys))
	for ks := range meta.keys {
		inst := r.instances[ks]
		if healthyOnly && !inst.Healthy {
			continue
		}
		out = append(out, copyInstance(inst))
	}
	sortInstances(out)
	return out
}

func sortInstances(insts []*Instance) {
	sort.Slice(insts, func(i, j int) bool { return insts[i].key().String() < insts[j].key().String() })
}

func (in *Instance) key() InstanceKey {
	return InstanceKey{in.Namespace, in.ServiceName, in.IP, in.Port}
}

// copyInstance 深拷贝（含 Metadata），外部拿到的事件/查询结果不会污染注册表。
func copyInstance(in *Instance) *Instance {
	c := *in
	c.Metadata = copyMetadata(in.Metadata)
	return &c
}

// copyMetadata 深拷贝元数据表（nil 原样返回）。
func copyMetadata(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	c := make(map[string]string, len(m))
	for k, v := range m {
		c[k] = v
	}
	return c
}

// sameMetadata 深比较两份元数据（nil 与空表视为相同）。
func sameMetadata(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}
