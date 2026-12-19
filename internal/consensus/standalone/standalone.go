// Package standalone 实现单机直通一致性层（design-m1 §5）：Propose 即
// 「LogStore 追加 → 立即 Apply」，全程持锁串行，天然满足单写者。
// M3 起 raft 包为集群实现，二者共用 consensus 接口。
package standalone

import (
	"context"
	"fmt"
	"sync"

	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/storage"
)

// Standalone 单机一致性实现；一把 mu 串行化全部写路径（§7.6 单写者）。
type Standalone struct {
	mu     sync.Mutex
	nodeID string
	store  *storage.LogStore
	sm     consensus.StateMachine
}

// New 构造即恢复：先重放 [snapIndex+1, LastIndex] 逐条 sm.Apply（重放期抑制事件），
// 完成后进入服务态。重放路径上的错误原样返回，使日志损坏检测得以生效。
func New(nodeID string, store *storage.LogStore, sm consensus.StateMachine) (*Standalone, error) {
	// 可选钩子探测：状态机实现 BeginReplay/EndReplay 即在重放期抑制事件广播。
	if ra, ok := sm.(interface {
		BeginReplay()
		EndReplay()
	}); ok {
		ra.BeginReplay()
		defer ra.EndReplay()
	}
	entries, err := store.Entries(store.SnapIndex()+1, store.LastIndex()+1)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if err := sm.Apply(e.Cmd); err != nil {
			return nil, fmt.Errorf("replay index %d (%s): %w", e.Index, e.Cmd.Type, err)
		}
	}
	return &Standalone{nodeID: nodeID, store: store, sm: sm}, nil
}

// Propose 串行执行日志追加 + Apply；错误仅可能来自存储层。
// Apply 对合法命令不允许失败：失败即编程错误，panic fail-fast（§5）。
func (s *Standalone) Propose(ctx context.Context, cmd consensus.Command) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := storage.Entry{Index: s.store.LastIndex() + 1, Term: 1, Cmd: cmd}
	if err := s.store.AppendEntries([]storage.Entry{entry}); err != nil {
		return err
	}
	if err := s.sm.Apply(cmd); err != nil {
		panic(fmt.Sprintf("consensus/standalone: apply failed at index %d: type=%s payload=%s: %v",
			entry.Index, cmd.Type, cmd.Payload, err))
	}
	return nil
}

// LeaderAddr 单机恒返回 nodeID。
func (s *Standalone) LeaderAddr() string { return s.nodeID }

// ReadIndex 实现 consensus.LinearizableReader：单机 Propose 同步完成追加与 Apply，
// LastIndex 即已应用点位，读本地状态天然线性一致（design-m4 §4.2）。
func (s *Standalone) ReadIndex(_ context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store.LastIndex(), nil
}

// WaitApplied 单机无需等待：ReadIndex 返回时状态机已包含该点位。
func (s *Standalone) WaitApplied(_ context.Context, _ uint64) error { return nil }

// Close 关闭存储（内部强制刷盘，含 interval 模式未落盘数据）。
func (s *Standalone) Close() error { return s.store.Close() }
