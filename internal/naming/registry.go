package naming

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/zelinw/mini-nacos/internal/consensus"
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
	Key       InstanceKey
	Namespace string
	Service   string
	Added     bool // Register 落地 → lease.Reset
	Removed   bool // Deregister/Evict 删除了实例 → lease.Remove
	Changed   bool // 状态真实变化 → 发布 ChangeEvent
	Instances []*Instance
}

// registry 内存注册表。一切变更只能经 apply（幂等，§7.2 矩阵），
// 唯一调用方是一致性层，天然串行；查询走读锁。
type registry struct {
	mu        sync.RWMutex
	services  map[string]*serviceMeta
	instances map[string]*Instance // key = InstanceKey.String()
	replaying atomic.Bool
}

func newRegistry() *registry {
	return &registry{
		services:  map[string]*serviceMeta{},
		instances: map[string]*Instance{},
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
		return r.applyRemove(p.Key), nil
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
	r.instances[key.String()] = &inst
	snap := r.snapshotLocked(inst.Namespace, inst.ServiceName, false)
	r.mu.Unlock()
	return applyEffect{
		Key: key, Namespace: inst.Namespace, Service: inst.ServiceName,
		Added: true, Changed: true, Instances: snap,
	}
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

// restoreFrom 快照恢复：清空后按实例列表重建（服务随实例派生；不发事件）。
func (r *registry) restoreFrom(insts []*Instance) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.services = map[string]*serviceMeta{}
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
		r.instances[key.String()] = c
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
func (r *registry) snapshotInstances(ns, svc string, healthyOnly bool) ([]*Instance, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	meta, ok := r.services[serviceKey(ns, svc)]
	if !ok {
		return nil, ErrServiceNotFound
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
	if in.Metadata != nil {
		c.Metadata = make(map[string]string, len(in.Metadata))
		for k, v := range in.Metadata {
			c.Metadata[k] = v
		}
	}
	return &c
}
