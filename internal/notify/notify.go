// Package notify 进程内事件总线的通用实现：仅在需要处订阅，发布在锁外、
// 每订阅者独立 goroutine + panic recover，慢订阅者不阻塞发布方。
// 语义与 design-m1 §7.4（naming.Notifier）一致，供 configsvc 等后续模块复用。
package notify

import (
	"log/slog"
	"sync"
)

type Notifier[T any] struct {
	mu   sync.Mutex
	subs []func(T)
	log  *slog.Logger
}

func New[T any](log *slog.Logger) *Notifier[T] {
	if log == nil {
		log = slog.Default()
	}
	return &Notifier[T]{log: log}
}

// Subscribe 注册订阅者；任意时刻可并发调用。
func (n *Notifier[T]) Subscribe(fn func(T)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.subs = append(n.subs, fn)
}

// Publish 快照订阅者后逐个投递（各自 goroutine）；ev 不应包含调用方的锁内状态。
func (n *Notifier[T]) Publish(ev T) {
	n.mu.Lock()
	subs := make([]func(T), len(n.subs))
	copy(subs, n.subs)
	n.mu.Unlock()
	for _, fn := range subs {
		go func(f func(T)) {
			defer func() {
				if r := recover(); r != nil {
					n.log.Error("event subscriber panicked", "panic", r)
				}
			}()
			f(ev)
		}(fn)
	}
}
