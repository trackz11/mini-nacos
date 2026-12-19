package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/internal/consensus"
)

func cmd(t string) consensus.Command {
	c, _ := consensus.NewCommand(consensus.CommandType(t), map[string]string{"k": "v"})
	return c
}

func open(t *testing.T) (*LogStore, string, string) {
	t.Helper()
	dir := t.TempDir()
	walDir, snapDir := filepath.Join(dir, "wal"), filepath.Join(dir, "snapshot")
	s, err := OpenLogStore(walDir, snapDir, "always", time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s, walDir, snapDir
}

func appendN(t *testing.T, s *LogStore, from, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		idx := uint64(from + i)
		require.NoError(t, s.AppendEntries([]Entry{{Index: idx, Term: 1, Cmd: cmd("Register")}}))
	}
}

func TestLogStore_AppendAndEntries(t *testing.T) {
	s, _, _ := open(t)
	appendN(t, s, 1, 5)
	require.Equal(t, uint64(5), s.LastIndex())
	require.Equal(t, uint64(1), s.LastTerm())

	all, err := s.Entries(1, 6)
	require.NoError(t, err)
	require.Len(t, all, 5)
	require.Equal(t, uint64(1), all[0].Index)
	require.Equal(t, uint64(5), all[4].Index)

	part, err := s.Entries(2, 4) // [2,4)
	require.NoError(t, err)
	require.Len(t, part, 2)
	require.Equal(t, uint64(2), part[0].Index)

	clip, err := s.Entries(4, 100) // 上界截断
	require.NoError(t, err)
	require.Len(t, clip, 2)

	term, err := s.Term(3)
	require.NoError(t, err)
	require.Equal(t, uint64(1), term)
	_, err = s.Term(9)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestLogStore_SegmentRolling(t *testing.T) {
	old := entriesPerSegment
	entriesPerSegment = 3
	t.Cleanup(func() { entriesPerSegment = old })

	s, walDir, _ := open(t)
	appendN(t, s, 1, 8) // 3 段：1-3、4-6、7-8
	require.Equal(t, uint64(8), s.LastIndex())

	segs, err := listSegments(walDir)
	require.NoError(t, err)
	require.Equal(t, []uint64{1, 4, 7}, segs)

	all, err := s.Entries(1, 9)
	require.NoError(t, err)
	require.Len(t, all, 8)
	cross, err := s.Entries(3, 6) // 跨段区间
	require.NoError(t, err)
	require.Len(t, cross, 3)

	// 同目录重开：状态恢复
	require.NoError(t, s.Close())
	s2, err := OpenLogStore(walDir, filepath.Join(filepath.Dir(walDir), "snapshot"), "always", time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s2.Close() })
	require.Equal(t, uint64(8), s2.LastIndex())
	appendN(t, s2, 9, 1)
	require.Equal(t, uint64(9), s2.LastIndex())
}

func TestLogStore_TornTail(t *testing.T) {
	s, walDir, snapDir := open(t)
	appendN(t, s, 1, 3)
	require.NoError(t, s.Close())
	// 人为追加半行
	f, err := os.OpenFile(filepath.Join(walDir, "00000001.log"), os.O_APPEND|os.O_WRONLY, 0o644)
	require.NoError(t, err)
	_, _ = f.WriteString(`{"index":4,"term":1,"cmd":{"ty`)
	require.NoError(t, f.Close())

	s2, err := OpenLogStore(walDir, snapDir, "always", time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s2.Close() })
	require.Equal(t, uint64(3), s2.LastIndex(), "torn tail should be truncated")
	appendN(t, s2, 4, 1) // 从 4 继续
	require.Equal(t, uint64(4), s2.LastIndex())
}

func TestLogStore_MidCorruptionFails(t *testing.T) {
	s, walDir, snapDir := open(t)
	appendN(t, s, 1, 3)
	require.NoError(t, s.Close())
	path := filepath.Join(walDir, "00000001.log")
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	lines := splitLines(string(raw))
	lines[1] = `{"index":2,"term":1,"cmd":{"type":"Register","payl` + "\n" // 第 2 行坏，第 3 行完好
	require.NoError(t, os.WriteFile(path, []byte(lines[0]+lines[1]+lines[2]), 0o644))

	_, err = OpenLogStore(walDir, snapDir, "always", time.Millisecond)
	require.ErrorContains(t, err, "middle corruption")
}

func TestLogStore_TruncateAfter(t *testing.T) {
	old := entriesPerSegment
	entriesPerSegment = 3
	t.Cleanup(func() { entriesPerSegment = old })

	s, _, _ := open(t)
	appendN(t, s, 1, 8)
	require.NoError(t, s.TruncateAfter(4)) // 保留 1-4
	require.Equal(t, uint64(4), s.LastIndex())
	appendN(t, s, 5, 2) // 重新追加 5-6
	require.Equal(t, uint64(6), s.LastIndex())
	all, err := s.Entries(1, 7)
	require.NoError(t, err)
	require.Len(t, all, 6)
}

func TestLogStore_SnapshotAndCompact(t *testing.T) {
	old := entriesPerSegment
	entriesPerSegment = 3
	t.Cleanup(func() { entriesPerSegment = old })

	s, walDir, snapDir := open(t)
	appendN(t, s, 1, 8)
	require.NoError(t, s.SaveSnapshot(5, 1, []byte(`{"x":1}`)))
	require.Equal(t, uint64(5), s.SnapIndex())
	require.NoError(t, s.CompactBefore(5)) // 删段 1-3

	// 被截断的区间报 ErrCompacted；快照点之后可读
	_, err := s.Entries(1, 6)
	require.ErrorIs(t, err, ErrCompacted)
	tail, err := s.Entries(5, 9)
	require.NoError(t, err)
	require.Len(t, tail, 4) // 5,6,7,8（含快照点自身）

	// LoadSnapshot
	idx, term, data, ok, err := s.LoadSnapshot()
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, uint64(5), idx)
	require.Equal(t, uint64(1), term)
	require.JSONEq(t, `{"x":1}`, string(data))

	// 重开：快照点保留、可继续追加
	require.NoError(t, s.Close())
	s2, err := OpenLogStore(walDir, snapDir, "always", time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s2.Close() })
	require.Equal(t, uint64(5), s2.SnapIndex())
	require.Equal(t, uint64(8), s2.LastIndex())
	_, err = s2.Entries(4, 6)
	require.ErrorIs(t, err, ErrCompacted)
}

func TestLogStore_MetaPersistence(t *testing.T) {
	s, walDir, snapDir := open(t)
	require.NoError(t, s.SaveMeta(Meta{CurrentTerm: 7, VotedFor: "n2"}))
	require.NoError(t, s.Close())

	s2, err := OpenLogStore(walDir, snapDir, "always", time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s2.Close() })
	m := s2.Meta()
	require.Equal(t, uint64(7), m.CurrentTerm)
	require.Equal(t, "n2", m.VotedFor)
}

func TestLogStore_NonContiguousAppendRejected(t *testing.T) {
	s, _, _ := open(t)
	appendN(t, s, 1, 2)
	err := s.AppendEntries([]Entry{{Index: 9, Term: 1, Cmd: cmd("Evict")}})
	require.ErrorContains(t, err, "non-contiguous")
}

// TestLogStore_SnapshotBeyondLog InstallSnapshot 场景：快照点越过本地日志末位，
// lastIndex 提升到快照点，后续条目衔接追加且重开可恢复。
func TestLogStore_SnapshotBeyondLog(t *testing.T) {
	s, walDir, snapDir := open(t)
	appendN(t, s, 1, 2)
	require.NoError(t, s.SaveSnapshot(6, 3, []byte(`{"x":1}`)))
	require.Equal(t, uint64(6), s.LastIndex())
	require.Equal(t, uint64(3), s.LastTerm())
	// 衔接追加 index 7：与活动段（1-2）不连续 → 自动滚新段
	require.NoError(t, s.AppendEntries([]Entry{{Index: 7, Term: 3, Cmd: cmd("Register")}}))
	require.Equal(t, uint64(7), s.LastIndex())

	require.NoError(t, s.Close())
	s2, err := OpenLogStore(walDir, snapDir, "always", time.Millisecond)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s2.Close() })
	require.Equal(t, uint64(7), s2.LastIndex())
	tail, err := s2.Entries(7, 8)
	require.NoError(t, err)
	require.Len(t, tail, 1)
	_, err = s2.Entries(2, 7) // 落在快照点之前 → ErrCompacted
	require.ErrorIs(t, err, ErrCompacted)
}

func splitLines(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			out = append(out, s[start:i+1])
			start = i + 1
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}
