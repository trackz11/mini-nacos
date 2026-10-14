package naming

import (
	"errors"
	"fmt"
	"time"
)

// InstanceKey 唯一确定一个实例；registry 与 lease 共用此 key 空间。
type InstanceKey struct {
	Namespace   string
	ServiceName string
	IP          string
	Port        int
}

// String 返回 "ns#svc#ip#port"，作为 registry 实例表的 key。
func (k InstanceKey) String() string {
	return fmt.Sprintf("%s#%s#%s#%d", k.Namespace, k.ServiceName, k.IP, k.Port)
}

// Instance 一个服务实例。RegisteredAt 取自 payload（Propose 侧生成），
// Apply 内不读系统时钟——重放与 M3 复制才能得到确定结果（§10 确定性守则）。
type Instance struct {
	Namespace    string            `json:"namespace"`
	ServiceName  string            `json:"serviceName"`
	IP           string            `json:"ip"`
	Port         int               `json:"port"`
	Weight       float64           `json:"weight"`
	Metadata     map[string]string `json:"metadata,omitempty"`
	Healthy      bool              `json:"healthy"`
	RegisteredAt time.Time         `json:"registeredAt"`
}

// 各命令的操作体，经 consensus.NewCommand 编码进 Command.Payload。

// RegisterPayload 注册命令；Apply 强制 Healthy=true（忽略传入值）。
type RegisterPayload struct {
	Instance Instance `json:"instance"`
}

// DeregisterPayload 主动注销命令。
type DeregisterPayload struct {
	Key InstanceKey `json:"key"`
}

// HealthPayload 承载 MarkUnhealthy（Healthy=false）与 MarkHealthy（Healthy=true）；
// Reason 记录来源："ttl"（巡检）或 "beat"（心跳复活）。
type HealthPayload struct {
	Key     InstanceKey `json:"key"`
	Healthy bool        `json:"healthy"`
	Reason  string      `json:"reason"`
}

// EvictPayload 摘除命令；Reason 目前恒为 "ttl"。
type EvictPayload struct {
	Key    InstanceKey `json:"key"`
	Reason string      `json:"reason"`
}

// 错误哨兵；handler 据此映射 HTTP 404。
var (
	ErrInstanceNotFound = errors.New("instance not found")
	ErrServiceNotFound  = errors.New("service not found")
)
