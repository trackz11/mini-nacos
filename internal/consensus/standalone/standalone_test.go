package standalone

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/storage"
)

// fakeSM 记录到达的命令序列；实现 BeginReplay/EndReplay 以验证重放钩子被探测。
type fakeSM struct {
	applied []consensus.Command

	failOn consensus.CommandType // 非空时 Apply 对该类型返回 errOn（模拟编程错误）
	errOn  error

	begins int // BeginReplay 调用次数
	ends   int // EndReplay 调用次数
}

func (f *fakeSM) Apply(cmd consensus.Command) error {
	if f.failOn != "" && cmd.Type == f.failOn {
		return f.errOn
	}
	f.applied = append(f.applied, cmd)
	return nil
}

func (f *fakeSM) BeginReplay() { f.begins++ }
func (f *fakeSM) EndReplay()   { f.ends++ }

// testCmd 构造带可区分 payload 的命令；map 序列化按 key 排序，结果确定。
func testCmd(t *testing.T, n int) consensus.Command {
	t.Helper()
	cmd, err := consensus.NewCommand(consensus.CmdRegister, map[string]int{"n": n})
	require.NoError(t, err)
	return cmd
}

func newStore(t *testing.T, dir string) *storage.LogStore {
	t.Helper()
	s, err := storage.OpenLogStore(dir, dir+"_snap", "always", time.Millisecond)
	require.NoError(t, err)
	return s
}

func TestStandalone_ProposeAppliesOnce(t *testing.T) {
	dir := t.TempDir()
	store := newStore(t, dir)
	sm := &fakeSM{}
	s, err := New("solo", store, sm)
	require.NoError(t, err)

	want := []consensus.Command{testCmd(t, 1), testCmd(t, 2), testCmd(t, 3)}
	for _, cmd := range want {
		require.NoError(t, s.Propose(context.Background(), cmd))
	}

	assert.Len(t, sm.applied, 3)      // 恰好 Apply 3 次
	assert.Equal(t, want, sm.applied) // 且顺序一致
	assert.Equal(t, uint64(3), store.LastIndex())
	assert.Equal(t, "solo", s.LeaderAddr())
	require.NoError(t, s.Close())
}

func TestStandalone_RecoverReplays(t *testing.T) {
	dir := t.TempDir()

	// 第一轮：写入 2 条后正常关闭
	store1 := newStore(t, dir)
	s1, err := New("solo", store1, &fakeSM{})
	require.NoError(t, err)
	require.NoError(t, s1.Propose(context.Background(), testCmd(t, 1)))
	require.NoError(t, s1.Propose(context.Background(), testCmd(t, 2)))
	require.NoError(t, s1.Close())

	// 同目录重建：构造即恢复，重放 2 条且重放钩子各调用一次
	store2 := newStore(t, dir)
	sm2 := &fakeSM{}
	s2, err := New("solo", store2, sm2)
	require.NoError(t, err)

	assert.Equal(t, []consensus.Command{testCmd(t, 1), testCmd(t, 2)}, sm2.applied)
	assert.Equal(t, 1, sm2.begins)
	assert.Equal(t, 1, sm2.ends)
	assert.Equal(t, uint64(2), store2.LastIndex())
	require.NoError(t, s2.Close())
}

func TestStandalone_ApplyErrorPanics(t *testing.T) {
	dir := t.TempDir()
	store := newStore(t, dir)
	sm := &fakeSM{failOn: consensus.CmdEvict, errOn: errors.New("boom")}
	s, err := New("solo", store, sm)
	require.NoError(t, err)
	defer s.Close()

	cmd, err := consensus.NewCommand(consensus.CmdEvict, map[string]string{"key": "public#svc#10.0.0.1#8080"})
	require.NoError(t, err)

	defer func() {
		r := recover()
		require.NotNil(t, r, "Apply 失败必须 fail-fast panic")
		msg := fmt.Sprint(r)
		assert.Contains(t, msg, "Evict")                    // panic 值携带命令 type
		assert.Contains(t, msg, "public#svc#10.0.0.1#8080") // 与 payload 内容
	}()
	_ = s.Propose(context.Background(), cmd)
	t.Fatal("Propose should have panicked")
}
