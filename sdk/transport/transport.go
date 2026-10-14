// Package transport 定义 SDK 的唯一传输抽象与帧信封（design-m2 §8.1）。
// 连接与重连是传输层的事，订阅重放归会话层；gRPC 实现二期在此接口下加入。
package transport

import (
	"context"
	"encoding/json"
	"errors"
)

// Message WS 帧信封：与服务端 /ws 网关完全一致（§6.1 帧协议表）。
type Message struct {
	Type string          `json:"type"`
	Seq  uint64          `json:"seq"`
	Data json.RawMessage `json:"data"`
}

// ErrClosed 传输已关闭后仍调用 Send/Dial 时返回。
var ErrClosed = errors.New("transport closed")

// Transport 传输抽象：服务端推送与应答共用一条入站通道。
type Transport interface {
	// Dial 建连；成功后 Recv 可用，断线由实现内部重连。
	Dial(ctx context.Context) error
	// Send 发送一帧；未连接或已关闭返回错误（会话层靠重连重放兜底）。
	Send(m Message) error
	// Recv 返回入站通道；通道跨重连持久。
	Recv() <-chan Message
	// OnReconnect 注册重连成功回调；会话层在此重放订阅。
	OnReconnect(fn func())
	// Close 关闭传输；幂等。
	Close() error
}
