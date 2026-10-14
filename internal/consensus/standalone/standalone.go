// Package standalone 实现 §5 的单机直通一致性层：Propose 即「WAL 追加 → 立即 Apply」，
// 全程持锁串行，天然满足单写者。M3 由 raft 包替换本实现，consensus 接口不变。
package standalone

import (
	"context"
	"fmt"
	"sync"

	"github.com/zelinw/mini-nacos/internal/consensus"
	"github.com/zelinw/mini-nacos/internal/storage"
)

// Standalone 单机一致性实现；一把 mu 串行化全部写路径（§7.6 单写者）。
type Standalone struct {
	mu     sync.Mutex
	nodeID string
	wal    *storage.WAL
	sm     consensus.StateMachine
}

// New 构造即恢复：先 wal.Replay 逐条 sm.Apply（重放期抑制事件，§7.4），完成后进入服务态。
// 重放路径上 apply 返回的错误原样返回，使 WAL 的损坏检测得以生效。
func New(nodeID string, wal *storage.WAL, sm consensus.StateMachine) (*Standalone, error) {
	// 可选钩子探测：状态机实现 BeginReplay/EndReplay 即在重放期抑制事件广播。
	// naming.Service 会实现这两个方法，方法名必须完全一致。
	if ra, ok := sm.(interface {
		BeginReplay()
		EndReplay()
	}); ok {
		ra.BeginReplay()
		defer ra.EndReplay()
	}
	err := wal.Replay(func(_ uint64, cmd consensus.Command) error {
		return sm.Apply(cmd)
	})
	if err != nil {
		return nil, err
	}
	return &Standalone{nodeID: nodeID, wal: wal, sm: sm}, nil
}

// Propose 串行执行 WAL 追加 + Apply 并等待应用完成；错误仅可能来自 WAL。
// ctx 已取消时返回 ctx.Err()。Apply 对合法命令不允许失败（§5）：
// 失败即编程错误，panic 并携带命令 type 与 payload 内容 fail-fast。
func (s *Standalone) Propose(ctx context.Context, cmd consensus.Command) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	index, err := s.wal.Append(cmd)
	if err != nil {
		return err
	}
	if err := s.sm.Apply(cmd); err != nil {
		panic(fmt.Sprintf("consensus/standalone: apply failed at index %d: type=%s payload=%s: %v",
			index, cmd.Type, cmd.Payload, err))
	}
	return nil
}

// LeaderAddr 单机恒返回 nodeID。
func (s *Standalone) LeaderAddr() string { return s.nodeID }

// Close 关闭 WAL（内部强制刷盘，含 interval 模式未落盘数据）。
func (s *Standalone) Close() error { return s.wal.Close() }
