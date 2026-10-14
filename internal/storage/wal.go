package storage

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zelinw/mini-nacos/internal/consensus"
)

// walTerm 单机 term 恒为 1；字段为 M3 Raft 预留（§6）。
const walTerm = 1

// walEntry 是 WAL 一行的编码形态（§6）：index/term 为日志层字段，cmd 嵌套其中。
type walEntry struct {
	Index uint64            `json:"index"`
	Term  uint64            `json:"term"`
	Cmd   consensus.Command `json:"cmd"`
}

// WAL 是 JSONL 追加写日志：单文件不滚动（分段与截断随 M3 快照引入）。
// 崩溃时半写是唯一预期损坏；一把 mu 串行化全部方法（§7.6）。
type WAL struct {
	mu        sync.Mutex
	f         *os.File
	path      string
	lastIndex uint64

	syncAlways   bool          // "always" 模式：每条 Append 后 f.Sync()
	syncInterval time.Duration // "interval" 模式：后台 goroutine 周期 Sync
	stopCh       chan struct{} // interval 模式专用；Close 时关闭
	doneCh       chan struct{} // interval 模式专用；syncer 退出时关闭
	closed       bool
}

// OpenWAL 打开（必要时创建，0755）dir 下的 wal.log 并恢复 lastIndex：
// 内部先跑一遍不应用任何状态机的 replay，仅推进 lastIndex 并截断尾部半行，
// 保证后续 Append 的 index 连续。syncMode 为 "always" 或 "interval"。
func OpenWAL(dir string, syncMode string, syncInterval time.Duration) (*WAL, error) {
	switch syncMode {
	case "always":
	case "interval":
		if syncInterval <= 0 {
			return nil, fmt.Errorf("storage: invalid sync interval %s: must be > 0 in interval mode", syncInterval)
		}
	default:
		return nil, fmt.Errorf(`storage: invalid sync mode %q: must be "always" or "interval"`, syncMode)
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: create wal dir %s: %w", dir, err)
	}
	path := filepath.Join(dir, "wal.log")
	// O_APPEND：写恒落在当前文件尾，重放/截断后无需手动 seek。
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("storage: open wal %s: %w", path, err)
	}

	w := &WAL{
		f:            f,
		path:         path,
		syncAlways:   syncMode == "always",
		syncInterval: syncInterval,
	}
	if err := w.replay(func(uint64, consensus.Command) error { return nil }); err != nil {
		f.Close()
		return nil, err
	}
	if !w.syncAlways {
		w.startSyncer()
	}
	return w, nil
}

// Append 追加一条命令，返回其 index（lastIndex+1，term 恒 1）。
// "always" 模式每条落盘即 Sync；"interval" 模式由后台 goroutine 定期 Sync。
func (w *WAL) Append(cmd consensus.Command) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, fmt.Errorf("storage: append to closed wal %s", w.path)
	}

	line, err := json.Marshal(walEntry{Index: w.lastIndex + 1, Term: walTerm, Cmd: cmd})
	if err != nil {
		return 0, fmt.Errorf("storage: encode wal record index %d: %w", w.lastIndex+1, err)
	}
	line = append(line, '\n')
	if _, err := w.f.Write(line); err != nil {
		return 0, fmt.Errorf("storage: write wal record index %d: %w", w.lastIndex+1, err)
	}
	if w.syncAlways {
		if err := w.f.Sync(); err != nil {
			return 0, fmt.Errorf("storage: sync wal %s: %w", w.path, err)
		}
	}
	w.lastIndex++
	return w.lastIndex, nil
}

// Replay 从文件头重放全部命令，逐条调用 apply（§6 损坏恢复算法）：
// 尾部损坏（EOF 前半行或最后一行解码失败）截断丢弃并正常返回；
// 中部损坏（坏行之后还有完整行）返回错误拒绝启动；apply 的错误原样上抛。
func (w *WAL) Replay(apply func(index uint64, cmd consensus.Command) error) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.replay(apply)
}

// replay 是损坏恢复扫描的核心；调用方须持 mu（OpenWAL 阶段对象尚未发布，可免）。
func (w *WAL) replay(apply func(index uint64, cmd consensus.Command) error) error {
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("storage: seek wal %s: %w", w.path, err)
	}
	r := bufio.NewReader(w.f)

	var (
		goodOffset int64  // 已成功解码的累计字节数
		lastIndex  uint64 // 文件内已确认连续的末尾 index
	)
	for {
		line, rerr := r.ReadBytes('\n')
		if rerr == nil {
			entry, derr := decodeEntry(line)
			if derr != nil || entry.Index != lastIndex+1 {
				// 坏行之后再无完整行 → 尾部损坏，截断属正常恢复（§6.3）；
				// 坏行之后还有完整行 → 中部损坏，拒绝启动（§6.4）。
				if _, err := r.ReadBytes('\n'); err == nil {
					return fmt.Errorf("storage: wal %s corrupted at offset %d (%s): refusing to start",
						w.path, goodOffset, corruptCause(derr, entry.Index, lastIndex+1))
				}
				return w.truncateTail(goodOffset, lastIndex)
			}
			if err := apply(entry.Index, entry.Cmd); err != nil {
				return err // 原样上抛，让上层（如 standalone 的损坏检测）处置
			}
			goodOffset += int64(len(line))
			lastIndex = entry.Index
			continue
		}
		if !errors.Is(rerr, io.EOF) {
			return fmt.Errorf("storage: read wal %s: %w", w.path, rerr)
		}
		if len(line) > 0 {
			// EOF 前的半行：崩溃半写，截断丢弃（§6.3）。
			return w.truncateTail(goodOffset, lastIndex)
		}
		w.lastIndex = lastIndex
		return nil
	}
}

// decodeEntry 解码单个 JSONL 行；行尾的 '\n' 由 json 容忍。
func decodeEntry(line []byte) (walEntry, error) {
	var e walEntry
	if err := json.Unmarshal(line, &e); err != nil {
		return walEntry{}, err
	}
	return e, nil
}

// corruptCause 给出坏行的可读原因：解码失败详情或 index 断档。
func corruptCause(derr error, got, want uint64) string {
	if derr != nil {
		return derr.Error()
	}
	return fmt.Sprintf("index gap: got %d, want %d", got, want)
}

// truncateTail 丢弃 goodOffset 起的尾部损坏内容，并把 lastIndex 固化为重放结果。
func (w *WAL) truncateTail(goodOffset int64, lastIndex uint64) error {
	if err := w.f.Truncate(goodOffset); err != nil {
		return fmt.Errorf("storage: truncate torn tail of wal %s at offset %d: %w", w.path, goodOffset, err)
	}
	w.lastIndex = lastIndex
	return nil
}

// LastIndex 返回已确认落盘的最后一条 index；空日志为 0。
func (w *WAL) LastIndex() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.lastIndex
}

// Close 强制刷盘（含 interval 模式尚未周期落盘的数据）后关闭文件；幂等。
func (w *WAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	stopCh, doneCh := w.stopCh, w.doneCh
	w.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
		<-doneCh // 等 syncer 退出，杜绝关文件后的并发 Sync
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	syncErr := w.f.Sync()
	closeErr := w.f.Close()
	if syncErr != nil {
		return fmt.Errorf("storage: sync wal %s on close: %w", w.path, syncErr)
	}
	return closeErr
}

// startSyncer 启动 interval 模式的后台刷盘 goroutine；周期失败不中断服务，
// 下个周期重试，Close 时仍有强制 Sync 兜底。
func (w *WAL) startSyncer() {
	w.stopCh = make(chan struct{})
	w.doneCh = make(chan struct{})
	go func() {
		defer close(w.doneCh)
		ticker := time.NewTicker(w.syncInterval)
		defer ticker.Stop()
		for {
			select {
			case <-w.stopCh:
				return
			case <-ticker.C:
				w.mu.Lock()
				if !w.closed {
					_ = w.f.Sync()
				}
				w.mu.Unlock()
			}
		}
	}()
}
