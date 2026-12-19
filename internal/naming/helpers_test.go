package naming

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/trackz11/mini-nacos/internal/config"
	"github.com/trackz11/mini-nacos/internal/consensus"
)

// fakeCons 记录 Propose 的命令并同步应用回状态机，模拟「提交即应用」的服务态路径。
type fakeCons struct {
	mu   sync.Mutex
	cmds []consensus.Command
	sm   consensus.StateMachine
}

func (f *fakeCons) Propose(ctx context.Context, cmd consensus.Command) error {
	f.mu.Lock()
	f.cmds = append(f.cmds, cmd)
	f.mu.Unlock()
	if f.sm != nil {
		return f.sm.Apply(cmd)
	}
	return nil
}

func (f *fakeCons) LeaderAddr() string { return "fake" }
func (f *fakeCons) Close() error       { return nil }

func (f *fakeCons) types() []consensus.CommandType {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]consensus.CommandType, 0, len(f.cmds))
	for _, c := range f.cmds {
		out = append(out, c.Type)
	}
	return out
}

func (f *fakeCons) hasType(t consensus.CommandType) bool {
	for _, got := range f.types() {
		if got == t {
			return true
		}
	}
	return false
}

// newTestService 构造接好 fakeCons 的 Service；日志丢弃。
func newTestService(t *testing.T, hb config.HeartbeatConfig) (*Service, *fakeCons) {
	t.Helper()
	fc := &fakeCons{}
	svc := New(hb, fc, slog.New(slog.NewTextHandler(io.Discard, nil)))
	fc.sm = svc
	t.Cleanup(svc.Close)
	return svc, fc
}

// eventually 轮询断言：事件/巡检是异步的，用超时等待代替 sleep。
func eventually(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}
