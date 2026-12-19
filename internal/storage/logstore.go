// Package storage 提供分段 WAL 日志存储（LogStore）与快照文件（design-m3 §4.5）：
// data/wal/00000001.log…（每 entriesPerSegment 条一段，JSONL 行格式与 M1/M2 兼容）
// + data/wal/meta.json（currentTerm/votedFor，投票前必须 fsync 的 Raft 正确性红线）
// + data/snapshot/NNNNNNNN.snap（状态机全量，原子写）。
// 恢复 = LoadSnapshot → 各状态机 Restore → 重放 (snapIndex, LastIndex] 增量。
package storage

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/trackz11/mini-nacos/internal/consensus"
)

// entriesPerSegment 每段日志条数；测试中可临时调小以覆盖跨段场景。
var entriesPerSegment = 1000

// ErrCompacted 请求的日志区间已被快照截断，调用方应改走 InstallSnapshot。
var ErrCompacted = errors.New("log compacted before requested index")

// ErrNotFound 请求的 index 超出日志范围。
var ErrNotFound = errors.New("log index out of range")

// Entry 一条已持久化的日志：Raft 的 index/term + 业务命令。
type Entry struct {
	Index uint64            `json:"index"`
	Term  uint64            `json:"term"`
	Cmd   consensus.Command `json:"cmd"`
}

// Meta Raft 必须先落盘再应答的元数据。
type Meta struct {
	CurrentTerm uint64 `json:"currentTerm"`
	VotedFor    string `json:"votedFor"`
}

// snapshotFile 快照文件内容。
type snapshotFile struct {
	LastIndex uint64          `json:"lastIndex"`
	LastTerm  uint64          `json:"lastTerm"`
	Data      json.RawMessage `json:"data"`
}

// LogStore 分段日志存储；所有方法线程安全（互斥锁串行，Append 为唯一写路径）。
type LogStore struct {
	walDir  string
	snapDir string

	mu        sync.Mutex
	f         *os.File // 活动段（追加写）
	base      uint64   // 活动段首 index
	count     int      // 活动段已有行数
	lastIndex uint64
	lastTerm  uint64
	snapIndex uint64 // 最新快照覆盖到的 index（0 = 无快照）
	snapTerm  uint64 // 快照点的 term（快照即有效末位时充当 lastTerm）
	meta      Meta

	syncMode     string
	syncInterval time.Duration
	stopSync     chan struct{}
	syncWG       sync.WaitGroup
}

// OpenLogStore 打开（或创建）walDir/snapDir，恢复 lastIndex/meta/快照点。
// 尾部半行按 M1 语义截断恢复；中部损坏拒绝启动。
func OpenLogStore(walDir, snapDir, syncMode string, syncInterval time.Duration) (*LogStore, error) {
	switch syncMode {
	case "always", "interval":
	default:
		return nil, fmt.Errorf("invalid sync mode %q", syncMode)
	}
	if syncMode == "interval" && syncInterval <= 0 {
		return nil, fmt.Errorf("interval sync mode requires positive interval")
	}
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		return nil, err
	}

	s := &LogStore{
		walDir:       walDir,
		snapDir:      snapDir,
		syncMode:     syncMode,
		syncInterval: syncInterval,
		stopSync:     make(chan struct{}),
	}

	if err := s.loadSnapshotInfo(); err != nil {
		return nil, err
	}
	if err := s.recoverSegments(); err != nil {
		return nil, err
	}
	meta, err := s.loadMeta()
	if err != nil {
		return nil, err
	}
	s.meta = meta

	if s.syncMode == "interval" {
		s.syncWG.Add(1)
		go s.syncLoop()
	}
	return s, nil
}

// ---------- 读路径 ----------

// LastIndex 返回最后一条日志的 index（空日志为 0）。
func (s *LogStore) LastIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastIndex
}

// LastTerm 返回最后一条日志的 term。
func (s *LogStore) LastTerm() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastTerm
}

// SnapIndex 返回最新快照覆盖到的 index（0 = 无快照）。
func (s *LogStore) SnapIndex() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.snapIndex
}

// Meta 返回当前元数据拷贝。
func (s *LogStore) Meta() Meta {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meta
}

// SaveMeta 持久化元数据（tmp+rename+fsync）。Raft 在投票/任期变更前调用。
func (s *LogStore) SaveMeta(m Meta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.meta = m
	return s.writeMetaLocked(m)
}

// Entries 返回 [lo, hi) 的日志；lo < snapIndex 返回 ErrCompacted，
// 区间与实际日志求交，越上界自动截断。
func (s *LogStore) Entries(lo, hi uint64) ([]Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if lo == 0 {
		lo = 1
	}
	if s.snapIndex > 0 && lo < s.snapIndex {
		return nil, ErrCompacted
	}
	if lo > s.lastIndex || lo >= hi {
		return []Entry{}, nil
	}
	if hi > s.lastIndex+1 {
		hi = s.lastIndex + 1
	}
	out := make([]Entry, 0, hi-lo)
	for _, seg := range s.segmentRangeLocked(lo, hi-1) {
		entries, err := s.readSegment(seg, lo, hi)
		if err != nil {
			return nil, err
		}
		out = append(out, entries...)
	}
	return out, nil
}

// Term 返回指定 index 的 term。index==0 返回 0（Raft 约定）。
func (s *LogStore) Term(index uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case index == 0:
		return 0, nil
	case index == s.lastIndex:
		return s.lastTerm, nil
	case index > s.lastIndex:
		return 0, ErrNotFound
	case s.snapIndex > 0 && index < s.snapIndex:
		return 0, ErrCompacted
	}
	// 覆盖该 index 的段不存在（冲突回退/截断的中间态）：按未找到处理，
	// 由 Raft 的 nextIndex 回退机制兜底重传。
	segs := s.segmentRangeLocked(index, index)
	if len(segs) == 0 {
		return 0, ErrNotFound
	}
	entries, err := s.readSegment(segs[0], index, index+1)
	if err != nil || len(entries) == 0 {
		return 0, ErrNotFound
	}
	return entries[0].Term, nil
}

// ---------- 写路径 ----------

// AppendEntries 追加一批连续日志（首 index 必须等于 lastIndex+1，Raft 单一写者保证）。
func (s *LogStore) AppendEntries(entries []Entry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		if e.Index != s.lastIndex+1 {
			return fmt.Errorf("non-contiguous append: got index %d, want %d", e.Index, s.lastIndex+1)
		}
		if err := s.appendLocked(e); err != nil {
			return err
		}
	}
	if s.syncMode == "always" {
		return s.f.Sync()
	}
	return nil
}

// TruncateAfter 删除 index 之后的所有日志（Follower 冲突回退）。
func (s *LogStore) TruncateAfter(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index >= s.lastIndex {
		return nil
	}
	// 删掉起始 index > index 的整段
	segs, err := listSegments(s.walDir)
	if err != nil {
		return err
	}
	for _, base := range segs {
		if base > index {
			path := segmentPath(s.walDir, base)
			if base == s.base { // 活动段被整体删除
				s.f.Close()
				s.f = nil
			}
			if err := os.Remove(path); err != nil {
				return err
			}
		}
	}
	// 重写保留段中 index 之后的部分
	keep := index
	for _, base := range segs {
		if base <= keep {
			if err := s.rewriteSegmentTail(base, keep); err != nil {
				return err
			}
		}
	}
	// 重开活动段并回退 lastIndex/lastTerm
	segs, err = listSegments(s.walDir)
	if err != nil {
		return err
	}
	newBase := segs[len(segs)-1]
	f, count, lastIdx, lastTerm, err := openActive(s.walDir, newBase)
	if err != nil {
		return err
	}
	s.f, s.base, s.count = f, newBase, count
	s.lastIndex, s.lastTerm = lastIdx, lastTerm
	return nil
}

// CompactBefore 删除完全位于 index 之前的旧段（保留包含 index 的段）。
func (s *LogStore) CompactBefore(index uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	segs, err := listSegments(s.walDir)
	if err != nil {
		return err
	}
	for _, base := range segs {
		segEnd := base + uint64(entriesPerSegment) - 1
		if segEnd < index && base != s.base { // 活动段永不删
			if err := os.Remove(segmentPath(s.walDir, base)); err != nil {
				return err
			}
		}
	}
	if index > s.snapIndex {
		s.snapIndex = index
	}
	return nil
}

// ---------- 快照 ----------

// SaveSnapshot 原子写入快照并清理更早的快照文件。
func (s *LogStore) SaveSnapshot(lastIndex, lastTerm uint64, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := json.Marshal(snapshotFile{LastIndex: lastIndex, LastTerm: lastTerm, Data: data})
	if err != nil {
		return err
	}
	tmp := filepath.Join(s.snapDir, fmt.Sprintf("%08d.snap.tmp", lastIndex))
	final := filepath.Join(s.snapDir, fmt.Sprintf("%08d.snap", lastIndex))
	if err := atomicWrite(tmp, final, raw); err != nil {
		return err
	}
	// 清理旧快照
	entries, _ := os.ReadDir(s.snapDir)
	for _, e := range entries {
		name := e.Name()
		if strings.HasSuffix(name, ".snap") && name != filepath.Base(final) {
			_ = os.Remove(filepath.Join(s.snapDir, name))
		}
	}
	if lastIndex > s.snapIndex {
		s.snapIndex = lastIndex
		s.snapTerm = lastTerm
	}
	// 快照点即日志有效末位：InstallSnapshot 到达时本地可能没有任何日志条目，
	// 不提升 lastIndex 会让 Leader 的 prevLogIndex 一致性检查永远失败（回退死循环）。
	if lastIndex > s.lastIndex {
		s.lastIndex = lastIndex
		s.lastTerm = lastTerm
	}
	return nil
}

// LoadSnapshot 读取最新快照；无快照时 ok=false。
func (s *LogStore) LoadSnapshot() (lastIndex, lastTerm uint64, data []byte, ok bool, err error) {
	entries, err := os.ReadDir(s.snapDir)
	if err != nil {
		return 0, 0, nil, false, err
	}
	var names []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".snap") {
			names = append(names, e.Name())
		}
	}
	if len(names) == 0 {
		return 0, 0, nil, false, nil
	}
	sort.Strings(names)
	raw, err := os.ReadFile(filepath.Join(s.snapDir, names[len(names)-1]))
	if err != nil {
		return 0, 0, nil, false, err
	}
	var sf snapshotFile
	if err := json.Unmarshal(raw, &sf); err != nil {
		return 0, 0, nil, false, fmt.Errorf("corrupt snapshot: %w", err)
	}
	return sf.LastIndex, sf.LastTerm, sf.Data, true, nil
}

// Close 停刷盘协程并关闭文件；幂等。
func (s *LogStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.stopSync:
		// 已关闭
	default:
		close(s.stopSync)
	}
	s.syncWG.Wait()
	if s.f != nil {
		if err := s.f.Sync(); err != nil {
			return err
		}
		err := s.f.Close()
		s.f = nil
		return err
	}
	return nil
}

// ---------- 内部实现 ----------

func (s *LogStore) appendLocked(e Entry) error {
	line, err := json.Marshal(e)
	if err != nil {
		return err
	}
	// 滚动新段的三个条件：无活动段 / 段满 / 段内序号不衔接
	//（快照提升 lastIndex 后，下一条与活动段内容不连续，必须开新段保持段内连续）
	if s.f == nil || s.count >= entriesPerSegment || s.base+uint64(s.count) != e.Index {
		if s.f != nil {
			if err := s.f.Sync(); err != nil {
				return err
			}
			if err := s.f.Close(); err != nil {
				return err
			}
		}
		f, err := os.OpenFile(segmentPath(s.walDir, e.Index), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		s.f, s.base, s.count = f, e.Index, 0
	}
	if _, err := s.f.Write(append(line, '\n')); err != nil {
		return err
	}
	s.count++
	s.lastIndex = e.Index
	s.lastTerm = e.Term
	return nil
}

// recoverSegments 扫描全部段：校验跨段 index 连续、尾部半行截断、中部损坏拒启。
func (s *LogStore) recoverSegments() error {
	segs, err := listSegments(s.walDir)
	if err != nil {
		return err
	}
	if len(segs) == 0 {
		// 空日志：建一个以 1 起始的段文件
		f, err := os.OpenFile(segmentPath(s.walDir, 1), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		s.f, s.base, s.count, s.lastIndex, s.lastTerm = f, 1, 0, 0, 0
		return nil
	}
	for i, base := range segs {
		good, entries, err := scanSegment(s.walDir, base)
		if err != nil {
			return err
		}
		if len(entries) == 0 && i < len(segs)-1 {
			return fmt.Errorf("empty middle segment %08d", base)
		}
		// 段内连续性
		want := base
		for _, e := range entries {
			if e.Index != want {
				return fmt.Errorf("segment %08d: non-contiguous index %d (want %d)", base, e.Index, want)
			}
			want++
		}
		// 跨段连续性：下一段首条 = 前段末条 + 1；或恰好衔接快照点（段间条目已被快照覆盖）
		if i > 0 && len(entries) > 0 {
			first := entries[0].Index
			prevLast := s.lastIndex // 前一非空段留下的末条 index
			if first != prevLast+1 && first != s.snapIndex+1 {
				return fmt.Errorf("gap between segments before %08d (first=%d prevLast=%d snap=%d)", base, first, prevLast, s.snapIndex)
			}
		}
		if len(entries) > 0 {
			s.lastIndex = entries[len(entries)-1].Index
			s.lastTerm = entries[len(entries)-1].Term
		}
		_ = good // 扫描副作用（尾部截断）已生效，偏移量此处不需要
	}
	// 打开活动段
	f, count, li, lt, err := openActive(s.walDir, segs[len(segs)-1])
	if err != nil {
		return err
	}
	s.f, s.base, s.count, s.lastIndex, s.lastTerm = f, segs[len(segs)-1], count, li, lt
	// 本地日志短于快照点（InstallSnapshot 后段被截净/为空）：快照点即有效末位
	if s.snapIndex > s.lastIndex {
		s.lastIndex, s.lastTerm = s.snapIndex, s.snapTerm
	}
	return nil
}

func (s *LogStore) loadSnapshotInfo() error {
	idx, term, _, ok, err := s.LoadSnapshot()
	if err != nil {
		return err
	}
	if ok {
		s.snapIndex = idx
		s.snapTerm = term
	}
	return nil
}

func (s *LogStore) segmentRangeLocked(lo, hi uint64) []uint64 {
	segs, _ := listSegments(s.walDir)
	var out []uint64
	for _, base := range segs {
		if base+uint64(entriesPerSegment)-1 < lo || base > hi {
			continue
		}
		out = append(out, base)
	}
	return out
}

func (s *LogStore) readSegment(base, lo, hi uint64) ([]Entry, error) {
	f, err := os.Open(segmentPath(s.walDir, base))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Entry
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 1<<20), 1<<20)
	for scanner.Scan() {
		var e Entry
		if err := json.Unmarshal(scanner.Bytes(), &e); err != nil {
			return nil, fmt.Errorf("segment %08d corrupt at line: %w", base, err)
		}
		if e.Index >= lo && e.Index < hi {
			out = append(out, e)
		}
		if e.Index >= hi {
			break
		}
	}
	return out, scanner.Err()
}

// rewriteSegmentTail 重写 base 段，仅保留 index ≤ keep 的行。
func (s *LogStore) rewriteSegmentTail(base, keep uint64) error {
	entries, err := s.readSegment(base, base, keep+1)
	if err != nil {
		return err
	}
	var buf bytes.Buffer
	for _, e := range entries {
		line, err := json.Marshal(e)
		if err != nil {
			return err
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	tmp := segmentPath(s.walDir, base) + ".tmp"
	return atomicWrite(tmp, segmentPath(s.walDir, base), buf.Bytes())
}

func (s *LogStore) loadMeta() (Meta, error) {
	raw, err := os.ReadFile(s.metaPath())
	if errors.Is(err, os.ErrNotExist) {
		return Meta{}, nil
	}
	if err != nil {
		return Meta{}, err
	}
	var m Meta
	if err := json.Unmarshal(raw, &m); err != nil {
		return Meta{}, fmt.Errorf("corrupt meta.json: %w", err)
	}
	return m, nil
}

func (s *LogStore) writeMetaLocked(m Meta) error {
	raw, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return atomicWrite(s.metaPath()+".tmp", s.metaPath(), raw)
}

func (s *LogStore) metaPath() string { return filepath.Join(s.walDir, "meta.json") }

func (s *LogStore) syncLoop() {
	defer s.syncWG.Done()
	t := time.NewTicker(s.syncInterval)
	defer t.Stop()
	for {
		select {
		case <-s.stopSync:
			return
		case <-t.C:
			s.mu.Lock()
			if s.f != nil {
				_ = s.f.Sync()
			}
			s.mu.Unlock()
		}
	}
}

// ---------- 段文件工具 ----------

func segmentPath(dir string, base uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%08d.log", base))
}

// listSegments 返回全部段的首 index（升序）。段名 = 段首 index。
func listSegments(dir string) ([]uint64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []uint64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") || strings.HasSuffix(name, ".tmp") {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(name, ".log"), 10, 64)
		if err != nil {
			continue // 无关文件忽略
		}
		bases = append(bases, n)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}

// scanSegment 扫描一段：返回累计字节（goodOffset 用）、条目；
// 尾部半行/坏行被截断（M1 语义）；坏行之后仍有完整行则报错（中部损坏拒启）。
func scanSegment(dir string, base uint64) (int64, []Entry, error) {
	path := segmentPath(dir, base)
	f, err := os.Open(path)
	if err != nil {
		return 0, nil, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	var (
		goodOffset int64
		entries    []Entry
		sawBad     bool
	)
	for {
		line, err := r.ReadBytes('\n')
		if len(line) > 0 {
			if line[len(line)-1] != '\n' { // 尾部半行
				sawBad = true
				break
			}
			var e Entry
			if jsonErr := json.Unmarshal(line, &e); jsonErr != nil {
				sawBad = true
				break
			}
			entries = append(entries, e)
			goodOffset += int64(len(line))
		}
		if err != nil {
			break // io.EOF
		}
	}
	if sawBad {
		// 判断坏行之后是否还有完整内容（中部损坏）
		rest, _ := r.ReadBytes('\n')
		if len(rest) > 0 {
			return 0, nil, fmt.Errorf("middle corruption in segment %08d", base)
		}
		// 尾部半行：以写句柄截断到 goodOffset
		w, err := os.OpenFile(path, os.O_WRONLY, 0)
		if err != nil {
			return 0, nil, err
		}
		defer w.Close()
		if err := w.Truncate(goodOffset); err != nil {
			return 0, nil, err
		}
	}
	return goodOffset, entries, nil
}

// openActive 打开 base 段为活动段，返回句柄/行数/最后 index/term。
func openActive(dir string, base uint64) (*os.File, int, uint64, uint64, error) {
	if _, entries, err := scanSegment(dir, base); err != nil {
		return nil, 0, 0, 0, err
	} else if len(entries) > 0 {
		last := entries[len(entries)-1]
		f, err := os.OpenFile(segmentPath(dir, base), os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return nil, 0, 0, 0, err
		}
		return f, len(entries), last.Index, last.Term, nil
	}
	f, err := os.OpenFile(segmentPath(dir, base), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	return f, 0, 0, 0, nil
}

func atomicWrite(tmp, final string, data []byte) error {
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	f, err := os.Open(tmp)
	if err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	return os.Rename(tmp, final)
}
