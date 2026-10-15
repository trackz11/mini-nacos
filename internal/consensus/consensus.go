// Package consensus 定义一致性层的命令与接口（§5）：纯接口/类型包，不含实现。
// M1 由 internal/consensus/standalone 直通实现，M3 可替换为 raft 而接口不变。
package consensus

import (
	"context"
	"encoding/json"
	"fmt"
)

// CommandType 写命令类型；一切内存变更都必须经 Command → Apply。
type CommandType string

const (
	CmdRegister      CommandType = "Register"
	CmdDeregister    CommandType = "Deregister"
	CmdMarkUnhealthy CommandType = "MarkUnhealthy"
	CmdMarkHealthy   CommandType = "MarkHealthy"
	CmdEvict         CommandType = "Evict"
	// M2：配置中心命令（design-m2 §4.1），由 configsvc 应用
	CmdPublishConfig CommandType = "PublishConfig"
	CmdDeleteConfig  CommandType = "DeleteConfig"
	// M3：认证与灰度命令（design-m3 §4.7），分别由 authsvc / configsvc 应用
	CmdUpsertUser  CommandType = "UpsertUser"
	CmdDeleteUser  CommandType = "DeleteUser"
	CmdPublishBeta CommandType = "PublishBeta"
	CmdBetaRelease CommandType = "BetaRelease"
	CmdBetaAbandon CommandType = "BetaAbandon"
	// M8：token 吊销命令（design-m8 §2.2），由 authsvc 应用
	CmdRevokeToken CommandType = "RevokeToken"
	// M5：命名空间命令（design-m5 §1），由 nssvc 应用
	CmdCreateNamespace CommandType = "CreateNamespace"
	CmdDeleteNamespace CommandType = "DeleteNamespace"
	// M6：服务级元数据与权重热调命令（design-m6 §1），由 naming 应用
	CmdUpdateService        CommandType = "UpdateService"
	CmdUpdateInstanceWeight CommandType = "UpdateInstanceWeight"
	// CmdNoop Raft Leader 上任时写入的占位命令（使先前 term 的条目可被提交）；
	// 由 Router 内部消化，不分发到业务状态机。
	CmdNoop CommandType = "Noop"
)

// Command 是写操作的唯一载体；Payload 用 RawMessage 保证嵌套 JSON 可读。
type Command struct {
	Type    CommandType     `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// NewCommand 集中完成 payload 序列化；v 为 nil 时 payload 为 "null"。
func NewCommand(t CommandType, v any) (Command, error) {
	payload, err := json.Marshal(v)
	if err != nil {
		return Command{}, fmt.Errorf("marshal payload for %s: %w", t, err)
	}
	return Command{Type: t, Payload: payload}, nil
}

// DecodePayload 集中完成 payload 反序列化。
func DecodePayload(c Command, v any) error {
	if err := json.Unmarshal(c.Payload, v); err != nil {
		return fmt.Errorf("decode payload for %s: %w", c.Type, err)
	}
	return nil
}

// StateMachine 由一致性层串行调用 Apply；实现必须幂等（§7.2），且 Apply 内只做纯内存操作。
type StateMachine interface{ Apply(cmd Command) error }

// SnapshotProvider 可选能力（M3）：状态机全量导出/恢复，供 Raft 快照与落后节点追平；
// Restore 实现内部自行抑制重放期事件。
type SnapshotProvider interface {
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}

// Consensus 写路径的唯一入口；单机实现全程串行，天然满足单写者。
type Consensus interface {
	Propose(ctx context.Context, cmd Command) error // 提交并等待应用完成
	LeaderAddr() string                             // 单机恒返回 NodeID
	Close() error
}

// NotLeaderError M1 不会产生；M3 集群下 Follower Propose 返回，Leader 为已知地址（空表示选举中）。
type NotLeaderError struct{ Leader string }

func (e *NotLeaderError) Error() string {
	if e.Leader == "" {
		return "not leader"
	}
	return "not leader, leader addr: " + e.Leader
}

// LinearizableReader 可选能力（M4，design-m4 §4）：读路径据此获得线性一致读。
// raft 实现完整 ReadIndex 协议；standalone 单机同步 Apply，天然线性一致。
// 非 Leader 或领导权确认失败时 ReadIndex 返回错误，调用方退化为本地读。
type LinearizableReader interface {
	// ReadIndex 记录当前 commitIndex 并向多数派发一轮心跳确认领导权，返回确认点位。
	ReadIndex(ctx context.Context) (uint64, error)
	// WaitApplied 阻塞直到状态机应用追平 index（或 ctx 取消/超时）。
	WaitApplied(ctx context.Context, index uint64) error
}
