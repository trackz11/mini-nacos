package naming

import (
	"log/slog"
	"sync"
)

// ChangeEvent 服务实例列表变更事件；Instances 为按 Key 排序的全量快照。
type ChangeEvent struct {
	Namespace   string
	ServiceName string
	Instances   []*Instance
}

// Notifier 进程内事件总线（§7.4）：仅在状态真实变化时发布，重放期间一律不发；
// 每个订阅者独立 goroutine + panic recover，慢订阅者不阻塞 Apply（发布在锁外）。
type Notifier struct {
	mu   sync.Mutex
	subs []func(ChangeEvent)
	log  *slog.Logger
}

func newNotifier(log *slog.Logger) *Notifier {
	return &Notifier{log: log}
}

// Subscribe 注册订阅者；可在任意时刻并发调用。
func (n *Notifier) Subscribe(fn func(ChangeEvent)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.subs = append(n.subs, fn)
}

func (n *Notifier) publish(ev ChangeEvent) {
	n.mu.Lock()
	subs := make([]func(ChangeEvent), len(n.subs))
	copy(subs, n.subs)
	n.mu.Unlock()
	for _, fn := range subs {
		go func(f func(ChangeEvent)) {
			defer func() {
				if r := recover(); r != nil {
					n.log.Error("change event subscriber panicked", "panic", r)
				}
			}()
			f(ev)
		}(fn)
	}
}
