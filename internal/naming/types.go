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
	Namespace   string            `json:"namespace"`
	ServiceName string            `json:"serviceName"`
	IP          string            `json:"ip"`
	Port        int               `json:"port"`
	Weight      float64           `json:"weight"`
	Metadata    map[string]string `json:"metadata,omitempty"`
	// Persistent 持久实例（M6，design-m6 §2.1）：true = 服务端探测保活、无 TTL 摘除；
	// 零值 false = 临时实例（客户端心跳），旧快照/旧请求天然兼容。
	Persistent bool `json:"persistent"`
	// Probe 持久实例探测方式："tcp"（缺省）或 "http"。
	Probe        string    `json:"probe,omitempty"`
	Healthy      bool      `json:"healthy"`
	RegisteredAt time.Time `json:"registeredAt"`
}

// ServiceInfo 服务维度信息（M6，design-m6 §1.1）；首次注册隐式创建（零值默认）。
type ServiceInfo struct {
	Namespace        string            `json:"namespace"`
	ServiceName      string            `json:"serviceName"`
	ProtectThreshold float64           `json:"protectThreshold"` // 0~1，健康占比低于它时 healthyOnly 查询返回全部（防雪崩）
	Metadata         map[string]string `json:"metadata,omitempty"`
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

// UpdateServicePayload 服务信息 upsert 命令（M6，design-m6 §1.1）；
// 幂等语义由 Apply 保证：threshold 与 metadata 全同为 no-op，且不触发实例推送。
type UpdateServicePayload struct {
	Info ServiceInfo `json:"info"`
}

// UpdateWeightPayload 权重热调命令（M6）：不重注册，订阅端 WRR 立即生效。
type UpdateWeightPayload struct {
	Key    InstanceKey `json:"key"`
	Weight float64     `json:"weight"`
}

// 错误哨兵；handler 据此映射 HTTP 404。
var (
	ErrInstanceNotFound = errors.New("instance not found")
	ErrServiceNotFound  = errors.New("service not found")
)
