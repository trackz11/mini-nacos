package naming

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/trackz11/mini-nacos/internal/config"
	"github.com/trackz11/mini-nacos/internal/consensus"
)

// leaseManager 心跳租约。lastBeat 是运行态：不进 WAL、重启从 now 重建
// （僵尸实例语义见规格 §6）；巡检绝不直接改内存，只产生命令走 Propose（§7.3）。
// M3 集群模式：巡检仅在 Leader 使能（SetEnabled），Leader 切换时先接管宽限再开启。
type leaseManager struct {
	mu       sync.Mutex
	lastBeat map[InstanceKey]time.Time
	cfg      config.HeartbeatConfig
	reg      *registry // 只读访问实例健康态
	propose  func(ctx context.Context, cmd consensus.Command) error
	enabled  atomic.Bool // 集群模式随领导权启停；单机模式恒 true

	wg sync.WaitGroup
}

func newLeaseManager(cfg config.HeartbeatConfig, reg *registry, propose func(context.Context, consensus.Command) error) *leaseManager {
	return &leaseManager{
		lastBeat: map[InstanceKey]time.Time{},
		cfg:      cfg,
		reg:      reg,
		propose:  propose,
	}
}

// Renew 心跳续约；实例不存在返回 ErrInstanceNotFound（HTTP 404，SDK 据此重注册）。
func (m *leaseManager) Renew(key InstanceKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.lastBeat[key]; !ok {
		return ErrInstanceNotFound
	}
	m.lastBeat[key] = time.Now()
	return nil
}

// Reset 是 Apply(Register) 的副作用：租约从 now 起算。
func (m *leaseManager) Reset(key InstanceKey) {
	m.mu.Lock()
	m.lastBeat[key] = time.Now()
	m.mu.Unlock()
}

// Remove 是 Apply(Deregister/Evict) 的副作用。
func (m *leaseManager) Remove(key InstanceKey) {
	m.mu.Lock()
	delete(m.lastBeat, key)
	m.mu.Unlock()
}

// Start 启动巡检协程；Close 等它退出（§7.6：lease.mu 与 registry 锁禁止同持）。
// 协程常驻，是否真正巡检由 enabled 控制（集群模式随领导权启停）。
func (m *leaseManager) Start(ctx context.Context) {
	m.enabled.Store(true)
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		ticker := time.NewTicker(m.cfg.CheckEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-ticker.C:
				if !m.enabled.Load() {
					continue
				}
				m.checkOnce(ctx, now)
			}
		}
	}()
}

func (m *leaseManager) Close() { m.wg.Wait() }

// SetEnabled 启停巡检（集群模式：仅 Leader 开启）。
func (m *leaseManager) SetEnabled(on bool) { m.enabled.Store(on) }

// resetAll 接管宽限：为注册表里的全部实例建立从 now 起算的租约。
// 新 Leader 的 lastBeat 是空的（心跳只落在旧 Leader），实例仅存在于状态机——
// 不重建租约会让巡检立刻把全部实例判超时摘除（design-m3 §4.8）。
func (m *leaseManager) resetAll(keys []InstanceKey) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, k := range keys {
		m.lastBeat[k] = now
	}
}

// checkOnce 全量扫描租约（1 万实例 O(n) 微秒级，>10 万再换时间轮）：
// 过期且健康 → Propose MarkUnhealthy；超过 EvictAfter → Propose Evict。
func (m *leaseManager) checkOnce(ctx context.Context, now time.Time) {
	type candidate struct {
		key  InstanceKey
		last time.Time
	}
	m.mu.Lock()
	cands := make([]candidate, 0, len(m.lastBeat))
	for k, lb := range m.lastBeat {
		if now.After(lb.Add(m.cfg.EvictAfter)) || now.After(lb.Add(m.cfg.LeaseTTL)) {
			cands = append(cands, candidate{key: k, last: lb})
		}
	}
	m.mu.Unlock()

	// 锁外读健康态（§7.6），再用 stillStale 二次确认未被并发 Beat 续期；
	// 残余竞态由下一次 Beat 的 MarkHealthy 自愈（§7.5）。
	for _, c := range cands {
		if ctx.Err() != nil {
			return
		}
		if now.After(c.last.Add(m.cfg.EvictAfter)) {
			if m.stillStale(c.key, c.last, now) {
				m.proposeCmd(ctx, consensus.CmdEvict, EvictPayload{Key: c.key, Reason: "ttl"})
			}
			continue
		}
		if inst, ok := m.reg.get(c.key); ok && inst.Healthy {
			if m.stillStale(c.key, c.last, now) {
				m.proposeCmd(ctx, consensus.CmdMarkUnhealthy, HealthPayload{Key: c.key, Healthy: false, Reason: "ttl"})
			}
		}
	}
}

// stillStale 复核租约既未续期也未被移除，且确实越过 LeaseTTL。
func (m *leaseManager) stillStale(key InstanceKey, was time.Time, now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.lastBeat[key]
	return ok && cur.Equal(was) && now.After(cur.Add(m.cfg.LeaseTTL))
}

// proposeCmd 构造并提交翻转命令。Propose 失败仅来自 WAL 故障或 ctx 取消，
// 进程此时已在不可恢复路径，忽略错误（standalone 对 Apply 编程错误会 panic）。
func (m *leaseManager) proposeCmd(ctx context.Context, t consensus.CommandType, v any) {
	cmd, err := consensus.NewCommand(t, v)
	if err != nil {
		return // 简单 payload 不会失败；防御性返回
	}
	_ = m.propose(ctx, cmd)
}
