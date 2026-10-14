// Package tracing 定义 trace id 契约：头名与 id 生成器均可整体替换（默认
// X-Trace-Id + crypto/rand 随机 hex；未来可换 W3C traceparent / OpenTelemetry
// bridge）。本包只依赖 stdlib；server 中间件负责入站清洗（Sanitize）、生成回退、
// 回写响应头与注入 context。
package tracing

import (
	"context"
	"crypto/rand"
	"encoding/hex"
)

// Tracer trace 方案契约：头名与 id 生成器均可替换（默认 X-Trace-Id + 随机 hex；
// 未来可换 W3C traceparent / OpenTelemetry bridge）。
type Tracer interface {
	Header() string // 携带与回写的头名
	NewID() string  // 生成新 trace id
}

// headerName 默认 trace 头名（与 M6 行为一致）。
const headerName = "X-Trace-Id"

// idBytes 新 id 的随机字节数：16 字节 → hex 编码 32 字符。
const idBytes = 16

// Default 默认 Tracer：头 "X-Trace-Id"；NewID = crypto/rand 16 字节 hex（32 字符）。
func Default() Tracer { return defaultTracer{} }

// defaultTracer 默认实现的零值形态。
type defaultTracer struct{}

// Header 返回携带与回写的头名。
func (defaultTracer) Header() string { return headerName }

// NewID 生成新 trace id；crypto/rand 失败即 panic——密码学随机源不可用属致命
// 错误，降级为可预测 id 反而危险。
func (defaultTracer) NewID() string {
	var b [idBytes]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("tracing: crypto/rand 读取失败: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}

// ctxKey context 私有 key：包内结构体类型，杜绝与其它包的 key 冲突。
type ctxKey struct{}

// WithID 将 trace id 注入 context，供下游 handler / 请求日志取用。
func WithID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

// FromContext 从 context 取 trace id；无则返回空串。
func FromContext(ctx context.Context) string {
	id, _ := ctx.Value(ctxKey{}).(string)
	return id
}

// maxIDLen 入站 id 长度上限：兼容常见 trace 头（如 W3C traceparent 55 字符）并留余量。
const maxIDLen = 64

// Sanitize 入站头白名单清洗：非空、全部可打印 ASCII（0x21~0x7E）、长度 ≤64 时
// 原样返回 (id, true)；否则 ("", false)，调用方应改用 NewID 生成。
// 动机：trace id 会被原样写进日志与响应头，控制字符 / 非 ASCII 可能造成日志
// 注入与响应头拆解，必须在入口按白名单放行。
func Sanitize(id string) (string, bool) {
	if id == "" || len(id) > maxIDLen {
		return "", false
	}
	for i := 0; i < len(id); i++ {
		if c := id[i]; c < 0x21 || c > 0x7e {
			return "", false
		}
	}
	return id, true
}
