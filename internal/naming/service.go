package naming

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/trackz11/mini-nacos/internal/config"
	"github.com/trackz11/mini-nacos/internal/consensus"
)

// Service 是命名服务门面（§7.5）：实现 consensus.StateMachine，
// handler 只与本类型交互，不接触 consensus。Start 与 New 分离：
// 先由一致性层重放恢复，再启动巡检。
type Service struct {
	cfg      config.HeartbeatConfig
	cons     consensus.Consensus
	reg      *registry
	lease    *leaseManager
	probe    *prober // M6：持久实例探测器（leader-only，随领导权启停）
	notifier *Notifier
	log      *slog.Logger

	cancel    context.CancelFunc
	startOnce sync.Once
	closeOnce sync.Once
}

// New 构造门面。cons 在测试中可为 fake（见 helpers_test.go）。
func New(cfg config.HeartbeatConfig, cons consensus.Consensus, logger *slog.Logger) *Service {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Service{
		cfg:      cfg,
		cons:     cons,
		log:      logger,
		reg:      newRegistry(),
		notifier: newNotifier(logger),
	}
	s.lease = newLeaseManager(cfg, s.reg, s.propose)
	s.probe = newProber(ProbeConfig{}, s.reg, s.propose) // 探测参数先取零值默认，Start 前 SetProbeConfig 覆盖
	return s
}

// BindConsensus 绑定一致性实现。bootstrap 必须先构造状态机（naming）再构造一致性层
// （standalone 需要状态机做重放），因此 New 允许 cons 为 nil、随后绑定；
// 绑定前调用写路径返回错误（重放路径只产生读副作用，不受影响）。仅允许绑定一次。
func (s *Service) BindConsensus(cons consensus.Consensus) {
	if s.cons == nil {
		s.cons = cons
	}
}

// propose 是 lease 翻转与 Beat 复活路径的提交入口；延迟解析 s.cons 以支持上述装配顺序。
func (s *Service) propose(ctx context.Context, cmd consensus.Command) error {
	if s.cons == nil {
		return errors.New("naming: consensus not bound yet")
	}
	return s.cons.Propose(ctx, cmd)
}

// Start 启动 lease 巡检与持久实例探测；ctx 取消即停止。重复调用无效果。
func (s *Service) Start(ctx context.Context) {
	s.startOnce.Do(func() {
		if ctx == nil {
			ctx = context.Background()
		}
		c, cancel := context.WithCancel(ctx)
		s.cancel = cancel
		s.lease.Start(c)
		s.probe.Start(c)
	})
}

// Close 停巡检/探测并等待退出；幂等。
func (s *Service) Close() {
	s.closeOnce.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		s.lease.Close()
		s.probe.Close()
	})
}

// RegisterInput 注册入参；namespace 缺省值由 HTTP 层补 "public"。
type RegisterInput struct {
	Namespace   string
	ServiceName string
	IP          string
	Port        int
	Weight      float64
	Metadata    map[string]string
	Persistent  bool   // M6：true = 持久实例（服务端探测保活，无 TTL 摘除）
	Probe       string // M6：持久实例探测方式，"tcp"（缺省）或 "http"
}

// ListResult 实例列表查询结果；Instances 按 Key 排序。
type ListResult struct {
	Namespace    string
	ServiceName  string
	Count        int
	HealthyCount int
	Instances    []*Instance
}

// Register 注册实例（重复注册按更新处理，幂等）；RegisteredAt 在此生成以保证重放确定性（§10）。
func (s *Service) Register(ctx context.Context, in RegisterInput) error {
	inst := Instance{
		Namespace:    in.Namespace,
		ServiceName:  in.ServiceName,
		IP:           in.IP,
		Port:         in.Port,
		Weight:       in.Weight,
		Metadata:     in.Metadata,
		Persistent:   in.Persistent,
		Probe:        in.Probe,
		RegisteredAt: time.Now(),
	}
	cmd, err := consensus.NewCommand(consensus.CmdRegister, RegisterPayload{Instance: inst})
	if err != nil {
		return err
	}
	return s.cons.Propose(ctx, cmd)
}

// Deregister 主动注销；实例不存在返回 ErrInstanceNotFound。
func (s *Service) Deregister(ctx context.Context, key InstanceKey) error {
	if _, ok := s.reg.get(key); !ok {
		return ErrInstanceNotFound
	}
	cmd, err := consensus.NewCommand(consensus.CmdDeregister, DeregisterPayload{Key: key})
	if err != nil {
		return err
	}
	return s.cons.Propose(ctx, cmd)
}

// Beat 心跳续约（纯内存，不走一致性层）。持久实例无租约，心跳直接 no-op 返回 OK
// （design-m6 §2.1，兼容 SDK 心跳循环、不触发 404 重注册）。不健康的实例收到心跳后
// 经 MarkHealthy 命令复活；若此刻已被 Evict，该命令落到 no-op 格子，无害（§7.5）。
func (s *Service) Beat(key InstanceKey) error {
	if inst, ok := s.reg.get(key); ok && inst.Persistent {
		return nil
	}
	if err := s.lease.Renew(key); err != nil {
		return err
	}
	if inst, ok := s.reg.get(key); ok && !inst.Healthy {
		cmd, err := consensus.NewCommand(consensus.CmdMarkHealthy, HealthPayload{Key: key, Healthy: true, Reason: "beat"})
		if err != nil {
			return err
		}
		return s.cons.Propose(context.Background(), cmd)
	}
	return nil
}

// ListInstances 查询实例列表；服务不存在返回 ErrServiceNotFound。
func (s *Service) ListInstances(ns, svc string, healthyOnly bool) (ListResult, error) {
	insts, err := s.reg.snapshotInstances(ns, svc, healthyOnly)
	if err != nil {
		return ListResult{}, err
	}
	res := ListResult{Namespace: ns, ServiceName: svc, Count: len(insts), Instances: insts}
	for _, inst := range insts {
		if inst.Healthy {
			res.HealthyCount++
		}
	}
	return res, nil
}

// ListServices 返回服务名分页（limit<=0 不限制）。
func (s *Service) ListServices(ns string, offset, limit int) ([]string, int) {
	return s.reg.listServices(ns, offset, limit)
}

// UpdateService 服务信息 upsert（M6，design-m6 §1.1）：原样提交，幂等语义由 Apply 保证
// （threshold 与 metadata 全同为 no-op，且不触发实例推送）。
func (s *Service) UpdateService(ctx context.Context, info ServiceInfo) error {
	cmd, err := consensus.NewCommand(consensus.CmdUpdateService, UpdateServicePayload{Info: info})
	if err != nil {
		return err
	}
	return s.propose(ctx, cmd)
}

// UpdateWeight 权重热调（M6）：weight ∈ (0,1000]，实例不存在返回 ErrInstanceNotFound。
func (s *Service) UpdateWeight(ctx context.Context, key InstanceKey, weight float64) error {
	if weight <= 0 || weight > 1000 {
		return fmt.Errorf("invalid weight %v: must be in (0,1000]", weight)
	}
	if _, ok := s.reg.get(key); !ok {
		return ErrInstanceNotFound
	}
	cmd, err := consensus.NewCommand(consensus.CmdUpdateInstanceWeight, UpdateWeightPayload{Key: key, Weight: weight})
	if err != nil {
		return err
	}
	return s.propose(ctx, cmd)
}

// ServiceInfo 查询服务级信息（M6）；实例计数由 server 层另行查询，这里只回服务信息。
func (s *Service) ServiceInfo(ns, svc string) (ServiceInfo, bool) {
	return s.reg.serviceInfo(ns, svc)
}

// InstanceCount 全部命名空间的实例总数（metrics 采集用）。
func (s *Service) InstanceCount() int {
	return len(s.reg.allInstances())
}

// Subscribe 订阅实例变更事件（M2 由 WS 网关订阅并转推）。
func (s *Service) Subscribe(fn func(ChangeEvent)) {
	s.notifier.Subscribe(fn)
}

// SetLeaseCheckEnabled 启停 TTL 巡检（集群模式：仅 Leader 开启，design-m3 §4.8）。
func (s *Service) SetLeaseCheckEnabled(on bool) { s.lease.SetEnabled(on) }

// SetProbeEnabled 启停持久实例探测（集群模式随领导权切换调用；standalone 由调用方保持开启）。
func (s *Service) SetProbeEnabled(on bool) { s.probe.SetEnabled(on) }

// SetProbeConfig 更新探测参数（Start 前调用，晚于 New 覆盖零值默认）。
func (s *Service) SetProbeConfig(cfg ProbeConfig) { s.probe.SetConfig(cfg) }

// TakeoverLeases 接管宽限：为全部临时实例从 now 重建租约；
// 新 Leader 上任时在开启巡检前调用，避免全量误摘（design-m3 §4.8）。
// 持久实例无租约、不参与宽限（否则会被新 Leader 按 TTL 误摘，design-m6 §2.1）。
func (s *Service) TakeoverLeases() {
	all := s.reg.instanceKeys()
	keys := make([]InstanceKey, 0, len(all))
	for _, k := range all {
		if inst, ok := s.reg.get(k); ok && !inst.Persistent {
			keys = append(keys, k)
		}
	}
	s.lease.resetAll(keys)
}

// snapshotV2 快照对象格式（M6，design-m6 §3）：instances + services 两段；
// 旧版本为数组格式（首字节 '['），按首字节区分。
type snapshotV2 struct {
	Instances []*Instance   `json:"instances"`
	Services  []ServiceInfo `json:"services"`
}

// SnapshotData 快照导出（v2）：全部实例（含健康态，不含运行态租约）+ 服务级信息。
func (s *Service) SnapshotData() ([]byte, error) {
	return json.Marshal(snapshotV2{
		Instances: s.reg.allInstances(),
		Services:  s.reg.sortedServiceInfos(),
	})
}

// RestoreData 快照恢复：清空注册表后重建，不发事件（租约由 TakeoverLeases/心跳建立）。
// 首字节 '[' 为 M5 及以前的旧数组格式——服务信息无记录，恢复时按实例重建零值默认；
// 否则按 v2 对象完整恢复（旧快照无 persistent 字段，反序列化零值即临时实例，语义不变）。
func (s *Service) RestoreData(data []byte) error {
	if len(data) > 0 && data[0] == '[' {
		var insts []*Instance
		if err := json.Unmarshal(data, &insts); err != nil {
			return err
		}
		s.reg.restoreFrom(insts, nil)
		return nil
	}
	var v2 snapshotV2
	if err := json.Unmarshal(data, &v2); err != nil {
		return err
	}
	s.reg.restoreFrom(v2.Instances, v2.Services)
	return nil
}

// Apply 实现 consensus.StateMachine：registry 变更 → lease 副作用 → 事件发布。
// 持久实例注册不建租约（M6，design-m6 §2.1）——保活只归探测器、摘除只归主动注销。
// 重放期间（BeginReplay/EndReplay 之间）副作用照常执行、事件被抑制。
func (s *Service) Apply(cmd consensus.Command) error {
	eff, err := s.reg.apply(cmd)
	if err != nil {
		return err
	}
	if eff.Added && !eff.Persistent {
		s.lease.Reset(eff.Key)
	}
	if eff.Removed {
		s.lease.Remove(eff.Key)
	}
	if eff.Changed && !s.reg.isReplaying() {
		s.notifier.publish(ChangeEvent{Namespace: eff.Namespace, ServiceName: eff.Service, Instances: eff.Instances})
	}
	return nil
}

// BeginReplay/EndReplay 供一致性层重放时抑制事件（standalone 经匿名接口断言调用，
// 方法名是与 internal/consensus/standalone 的约定，不可更改）。
func (s *Service) BeginReplay() { s.reg.BeginReplay() }
func (s *Service) EndReplay()   { s.reg.EndReplay() }
