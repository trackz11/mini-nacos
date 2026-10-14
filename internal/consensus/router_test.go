package consensus

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// fakeSM 记录收到的命令；可选择性实现 replayAware。
type fakeSM struct {
	mu      sync.Mutex
	applied []Command
	begins  int
	ends    int
	replay  bool
}

func (f *fakeSM) Apply(cmd Command) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = append(f.applied, cmd)
	return nil
}

func (f *fakeSM) BeginReplay() { f.mu.Lock(); f.begins++; f.replay = true; f.mu.Unlock() }
func (f *fakeSM) EndReplay()   { f.mu.Lock(); f.ends++; f.replay = false; f.mu.Unlock() }

func TestRouter_DispatchAndUnknown(t *testing.T) {
	namingSM, configSM := &fakeSM{}, &fakeSM{}
	r := NewRouter()
	r.Register(CmdRegister, namingSM)
	r.Register(CmdPublishConfig, configSM)

	require.NoError(t, r.Apply(Command{Type: CmdRegister}))
	require.NoError(t, r.Apply(Command{Type: CmdPublishConfig}))
	require.Len(t, namingSM.applied, 1)
	require.Len(t, configSM.applied, 1)

	err := r.Apply(Command{Type: "Bogus"})
	require.ErrorContains(t, err, "no state machine registered")
}

func TestRouter_ReplayForwarding(t *testing.T) {
	withHooks, plain := &fakeSM{}, &fakeSM{}
	r := NewRouter()
	r.Register(CmdRegister, withHooks)
	r.Register(CmdPublishConfig, plain) // 未实现 replayAware，转发时安全跳过

	// Router 自身满足 standalone 的匿名接口断言
	var _ interface {
		BeginReplay()
		EndReplay()
	} = r

	r.BeginReplay()
	require.Equal(t, 1, withHooks.begins)
	require.True(t, withHooks.replay)
	r.EndReplay()
	require.Equal(t, 1, withHooks.ends)
	require.False(t, withHooks.replay)
}
