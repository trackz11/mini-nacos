package storage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/zelinw/mini-nacos/internal/consensus"
)

// testCmd 构造带可区分 payload 的命令；map 序列化按 key 排序，结果确定。
func testCmd(t *testing.T, n int) consensus.Command {
	t.Helper()
	cmd, err := consensus.NewCommand(consensus.CmdRegister, map[string]int{"n": n})
	require.NoError(t, err)
	return cmd
}

func openAlways(t *testing.T, dir string) *WAL {
	t.Helper()
	w, err := OpenWAL(dir, "always", 0)
	require.NoError(t, err)
	return w
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	return strings.Split(strings.TrimSuffix(string(raw), "\n"), "\n")
}

func TestWAL_AppendReplay(t *testing.T) {
	dir := t.TempDir()
	w := openAlways(t, dir)

	for i := 1; i <= 3; i++ {
		index, err := w.Append(testCmd(t, i))
		require.NoError(t, err)
		assert.Equal(t, uint64(i), index)
	}
	assert.Equal(t, uint64(3), w.LastIndex())
	require.NoError(t, w.Close())

	// 行格式钉死为 §6 的嵌套形态
	logPath := filepath.Join(dir, "wal.log")
	lines := readLines(t, logPath)
	require.Len(t, lines, 3)
	assert.JSONEq(t, `{"index":1,"term":1,"cmd":{"type":"Register","payload":{"n":1}}}`, lines[0])

	// 重开重放：3 条一致且 index 1,2,3
	w2 := openAlways(t, dir)
	defer w2.Close()
	var (
		indexes []uint64
		applied []consensus.Command
	)
	require.NoError(t, w2.Replay(func(index uint64, cmd consensus.Command) error {
		indexes = append(indexes, index)
		applied = append(applied, cmd)
		return nil
	}))
	assert.Equal(t, []uint64{1, 2, 3}, indexes)
	assert.Equal(t, []consensus.Command{testCmd(t, 1), testCmd(t, 2), testCmd(t, 3)}, applied)
	assert.Equal(t, uint64(3), w2.LastIndex())
}

func TestWAL_TornTail(t *testing.T) {
	dir := t.TempDir()
	w := openAlways(t, dir)
	for i := 1; i <= 3; i++ {
		_, err := w.Append(testCmd(t, i))
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())

	// 手工制造崩溃半行：无结尾 '\n' 的 JSON 碎片
	logPath := filepath.Join(dir, "wal.log")
	intact := readLines(t, logPath)
	f, err := os.OpenFile(logPath, os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	_, err = f.WriteString(`{"index":4,"term":1,"cmd":{"type":"Register","pay`)
	require.NoError(t, err)
	require.NoError(t, f.Close())

	w2 := openAlways(t, dir)
	defer w2.Close()
	applied := 0
	require.NoError(t, w2.Replay(func(index uint64, cmd consensus.Command) error {
		applied++
		return nil
	}))
	assert.Equal(t, 3, applied) // 半行不应用
	assert.Equal(t, uint64(3), w2.LastIndex())

	// 尾部被截断，文件回到 3 条完好状态
	assert.Equal(t, intact, readLines(t, logPath))

	// 截断后 Append 从 index 4 连续
	index, err := w2.Append(testCmd(t, 4))
	require.NoError(t, err)
	assert.Equal(t, uint64(4), index)
	assert.Len(t, readLines(t, logPath), 4)
}

func TestWAL_MidCorruptionFails(t *testing.T) {
	dir := t.TempDir()
	w := openAlways(t, dir)
	for i := 1; i <= 3; i++ {
		_, err := w.Append(testCmd(t, i))
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())

	// 第 2 行损坏（仍以 '\n' 结尾），第 3 行完好 → 中部损坏
	logPath := filepath.Join(dir, "wal.log")
	corrupted := readLines(t, logPath)
	require.Len(t, corrupted, 3)
	corrupted[1] = `{"index":2,"term":1,"cmd":BROKEN`
	require.NoError(t, os.WriteFile(logPath, []byte(strings.Join(corrupted, "\n")+"\n"), 0o644))

	_, err := OpenWAL(dir, "always", 0)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "corrupted at offset")

	// 拒启时不得截断文件（宁可人工介入，不可静默丢日志）
	assert.Equal(t, corrupted, readLines(t, logPath))
}

func TestWAL_EmptyOpen(t *testing.T) {
	dir := t.TempDir()
	w := openAlways(t, dir)
	assert.Equal(t, uint64(0), w.LastIndex())

	info, err := os.Stat(filepath.Join(dir, "wal.log"))
	require.NoError(t, err) // 目录与文件均已创建
	assert.Zero(t, info.Size())

	var applied int
	require.NoError(t, w.Replay(func(index uint64, cmd consensus.Command) error {
		applied++
		return nil
	}))
	assert.Zero(t, applied)
	require.NoError(t, w.Close())
}

func TestWAL_IntervalFlushOnClose(t *testing.T) {
	dir := t.TempDir()
	w, err := OpenWAL(dir, "interval", 50*time.Millisecond)
	require.NoError(t, err)

	// 短间隔连续追加，不等 ticker 周期
	for i := 1; i <= 2; i++ {
		_, err := w.Append(testCmd(t, i))
		require.NoError(t, err)
	}
	require.NoError(t, w.Close()) // Close 强制刷盘

	// 重开数据完整
	w2 := openAlways(t, dir)
	defer w2.Close()
	assert.Equal(t, uint64(2), w2.LastIndex())
	applied := 0
	require.NoError(t, w2.Replay(func(index uint64, cmd consensus.Command) error {
		applied++
		return nil
	}))
	assert.Equal(t, 2, applied)
}
