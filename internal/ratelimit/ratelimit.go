// Package ratelimit 定义限流契约：Allow(key) 返回是否放行，key 维度由调用方决定
// （全局单 key / remote IP）。默认实现为手写令牌桶（mutex + 时间补偿补充），
// 零第三方依赖；Noop 为默认形态——关闭限流时行为与不限流完全一致。
package ratelimit

import (
	"sync"
	"time"
)

// nowFn 时钟缝：包内私有变量（默认 time.Now），测试同包替换以精确驱动令牌桶数学。
var nowFn = time.Now

// Limiter 限流契约：Allow 返回是否放行；key 维度由调用方决定（全局/remote IP）。
type Limiter interface {
	Allow(key string) bool
}

// Noop 恒放行：限流关闭时的默认形态。
func Noop() Limiter { return noop{} }

type noop struct{}

// Allow 恒返回 true。
func (noop) Allow(string) bool { return true }

// tokenBucket 手写令牌桶：mutex 保护，Allow 时按流逝时间补充（封顶 burst）后扣 1。
// 补充按纳秒整数换算（elapsedNS × rps / 1e9），测试选可整除的时间步长即可精确断言。
type tokenBucket struct {
	mu     sync.Mutex
	rps    float64   // 每秒补充速率（>0）
	burst  float64   // 桶容量上限
	tokens float64   // 当前令牌数（初始满桶）
	last   time.Time // 上次补充时间
}

// newBucket 构造满桶；now 由调用方传入（PerIP 需与其 lastSeen 同源同时刻）。
func newBucket(rps float64, burst int, now time.Time) *tokenBucket {
	return &tokenBucket{rps: rps, burst: float64(burst), tokens: float64(burst), last: now}
}

// allow 尝试扣 1 个令牌：先按自上次以来的流逝时间补充（浮点累加，封顶 burst），
// 有余量则扣 1 放行。
func (b *tokenBucket) allow() bool {
	now := nowFn()
	b.mu.Lock()
	defer b.mu.Unlock()
	if elapsed := now.Sub(b.last).Nanoseconds(); elapsed > 0 {
		b.tokens = min(b.burst, b.tokens+float64(elapsed)*b.rps/1e9)
	}
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

// Allow 忽略 key：全局桶所有 key 共享同一只桶。
func (b *tokenBucket) Allow(string) bool { return b.allow() }

// Global 全局令牌桶：所有 key 共享一只桶。
// 参数规范化（不 panic）：rps<=0 视为关闭限流 → Noop 语义恒放行；burst<1 规范为 1
// （配置来自 CLI/env，脏值不应导致启动失败）。
func Global(rps float64, burst int) Limiter {
	if rps <= 0 {
		return Noop()
	}
	if burst < 1 {
		burst = 1
	}
	return newBucket(rps, burst, nowFn())
}

const (
	maxKeys     = 4096             // key 数超过该值时触发一次顺手清理
	idleAfter   = 10 * time.Minute // 清理超过该时长未见过的 key
	gcMinPeriod = time.Minute      // 两次清理的最小间隔（保证摊销：清不出东西时不高频重扫）
)

// perIP 每 key（如 remote IP）一只令牌桶 + lastSeen 惰性 GC：map 超过 maxKeys 时
// 在请求路径上顺手清理长期未见的 key（摊销），不启动定时协程。
type perIP struct {
	mu      sync.Mutex
	rps     float64
	burst   int
	buckets map[string]*ipBucket
	lastGC  time.Time // 上次清理时刻（配合 gcMinPeriod 摊销）
}

// ipBucket 单 key 的桶与其最近活跃时间。
type ipBucket struct {
	*tokenBucket
	lastSeen time.Time
}

// PerIP 每 key（如 remote IP）独立限流；参数规范化同 Global。
func PerIP(rps float64, burst int) Limiter {
	if rps <= 0 {
		return Noop()
	}
	if burst < 1 {
		burst = 1
	}
	return &perIP{rps: rps, burst: burst, buckets: map[string]*ipBucket{}}
}

// Allow 取该 key 的桶（无则建），更新 lastSeen，必要时顺手 GC，再走令牌桶判定。
func (p *perIP) Allow(key string) bool {
	now := nowFn()
	p.mu.Lock()
	b := p.buckets[key]
	if b == nil {
		b = &ipBucket{tokenBucket: newBucket(p.rps, p.burst, now), lastSeen: now}
		p.buckets[key] = b
	}
	b.lastSeen = now
	if len(p.buckets) > maxKeys && now.Sub(p.lastGC) >= gcMinPeriod {
		p.gcLocked(now)
	}
	p.mu.Unlock()
	return b.allow()
}

// gcLocked 删除超过 idleAfter 未见过的 key；调用方须持 p.mu。
func (p *perIP) gcLocked(now time.Time) {
	p.lastGC = now
	for k, b := range p.buckets {
		if now.Sub(b.lastSeen) > idleAfter {
			delete(p.buckets, k)
		}
	}
}
