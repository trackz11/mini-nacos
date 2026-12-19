// Package nssvc 实现命名空间管理（design-m5 §1）：命名空间表全内存、写操作经 Command → 一致性层，
// 「日志即存储」，重启由 WAL 重放重建。隐式命名空间 "public" 不进表：恒存在、不可创建/删除，
// List/Count/Snapshot 只覆盖显式记录，Exists 对 public 恒真。
package nssvc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/trackz11/mini-nacos/internal/consensus"
)

// implicitNS 隐式命名空间 ID：不进状态机，恒存在且不可增删。
const implicitNS = "public"

// Namespace 一条命名空间记录；ID 即各 API 的 namespace 参数。
type Namespace struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	CreatedAt   time.Time `json:"createdAt"` // Propose 侧生成，Apply 不读时钟
}

// 命令 payload（CmdCreateNamespace / CmdDeleteNamespace）。

type CreateNamespacePayload struct {
	Namespace Namespace
}

type DeleteNamespacePayload struct {
	ID string
}

var (
	ErrNamespaceNotFound = errors.New("namespace not found")
	ErrImplicitNamespace = errors.New(`namespace "public" is implicit and cannot be created or deleted`)
)

var idRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// Service 命名空间门面：实现 consensus.StateMachine 与重放抑制钩子。
type Service struct {
	cons       consensus.Consensus
	mu         sync.RWMutex
	namespaces map[string]*Namespace // key = ID；仅显式记录，不含隐式 public
	replaying  atomic.Bool
	log        *slog.Logger
}

func New(logger *slog.Logger) *Service {
	return &Service{
		namespaces: map[string]*Namespace{},
		log:        logger,
	}
}

// BindConsensus 绑定一致性实现（与 authsvc/configsvc 同模式：装配顺序需要先建状态机）。
func (s *Service) BindConsensus(cons consensus.Consensus) {
	if s.cons == nil {
		s.cons = cons
	}
}

// BeginReplay/EndReplay 供 Router 在 WAL 重放期间转发；本状态机无事件，保持模式一致。
func (s *Service) BeginReplay() { s.replaying.Store(true) }
func (s *Service) EndReplay()   { s.replaying.Store(false) }

// Create 创建命名空间：校验入参后补 CreatedAt 再提交命令（覆盖语义由 Apply 幂等保证）。
func (s *Service) Create(ctx context.Context, ns Namespace) error {
	if !idRe.MatchString(ns.ID) {
		return fmt.Errorf("nssvc: invalid id %q", ns.ID)
	}
	if ns.ID == implicitNS {
		return ErrImplicitNamespace
	}
	if s.cons == nil {
		return errors.New("nssvc: consensus not bound yet")
	}
	ns.CreatedAt = time.Now()
	cmd, err := consensus.NewCommand(consensus.CmdCreateNamespace, CreateNamespacePayload{Namespace: ns})
	if err != nil {
		return err
	}
	return s.cons.Propose(ctx, cmd)
}

// Delete 删除命名空间；public 不可删、不存在返回 ErrNamespaceNotFound（均不进日志）。
func (s *Service) Delete(ctx context.Context, id string) error {
	if id == implicitNS {
		return ErrImplicitNamespace
	}
	if !s.Exists(id) {
		return ErrNamespaceNotFound
	}
	if s.cons == nil {
		return errors.New("nssvc: consensus not bound yet")
	}
	cmd, err := consensus.NewCommand(consensus.CmdDeleteNamespace, DeleteNamespacePayload{ID: id})
	if err != nil {
		return err
	}
	return s.cons.Propose(ctx, cmd)
}

// List 返回显式命名空间拷贝，按 ID 升序（不含隐式 public）。
func (s *Service) List() []Namespace {
	s.mu.RLock()
	out := make([]Namespace, 0, len(s.namespaces))
	for _, ns := range s.namespaces {
		out = append(out, *ns)
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// Exists 命名空间是否可用：隐式 public 恒真；否则查显式记录。
func (s *Service) Exists(id string) bool {
	if id == implicitNS {
		return true
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.namespaces[id]
	return ok
}

// Count 显式命名空间数（隐式 public 不计）。
func (s *Service) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.namespaces)
}

// Apply 实现 consensus.StateMachine：幂等矩阵——create 不存在插入、Name/Description 全同 no-op、
// 否则更新且 CreatedAt 保持首次值；delete 不存在 no-op。合法命令不允许失败，失败即编程错误。
func (s *Service) Apply(cmd consensus.Command) error {
	switch cmd.Type {
	case consensus.CmdCreateNamespace:
		var p CreateNamespacePayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyCreate(p.Namespace)
		return nil
	case consensus.CmdDeleteNamespace:
		var p DeleteNamespacePayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyDelete(p.ID)
		return nil
	default:
		return fmt.Errorf("nssvc: unknown command type %q", cmd.Type)
	}
}

// applyCreate 幂等：不存在→插入；Name/Description 全同→no-op（快照字节稳定）；
// 否则仅更新 Name/Description，CreatedAt 保持首次值。
func (s *Service) applyCreate(ns Namespace) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, ok := s.namespaces[ns.ID]
	if !ok {
		c := ns
		s.namespaces[ns.ID] = &c
		return
	}
	if old.Name == ns.Name && old.Description == ns.Description {
		return
	}
	c := *old
	c.Name, c.Description = ns.Name, ns.Description
	s.namespaces[ns.ID] = &c
}

// applyDelete：不存在为 no-op（重放安全）。
func (s *Service) applyDelete(id string) {
	s.mu.Lock()
	delete(s.namespaces, id)
	s.mu.Unlock()
}

// SnapshotData 导出显式命名空间，按 ID 升序保证字节稳定。
func (s *Service) SnapshotData() ([]byte, error) {
	s.mu.RLock()
	out := make([]Namespace, 0, len(s.namespaces))
	for _, ns := range s.namespaces {
		out = append(out, *ns)
	}
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return json.Marshal(out)
}

// RestoreData 清空后整体恢复（快照聚合 / InstallSnapshot 路径）；非法字节报错且不改动现态。
func (s *Service) RestoreData(data []byte) error {
	var list []Namespace
	if err := json.Unmarshal(data, &list); err != nil {
		return fmt.Errorf("nssvc: decode snapshot: %w", err)
	}
	nsMap := make(map[string]*Namespace, len(list))
	for _, ns := range list {
		c := ns
		nsMap[c.ID] = &c
	}
	s.mu.Lock()
	s.namespaces = nsMap
	s.mu.Unlock()
	return nil
}
