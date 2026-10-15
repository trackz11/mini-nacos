// failover.go 实现 SDK 本地容灾快照的文件存取与降级启动入口（design-m8 §1）。
// 快照为单个 JSON 文件（{dir}/mininacos-failover.json，0600，原子写 tmp+rename），
// 内容可能敏感，目录由调用方指定并自行做好权限管控。
package mininacos

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zelinw/mini-nacos/sdk/session"
)

const (
	// failoverFile 快照文件名（design-m8 §1.2）。
	failoverFile = "mininacos-failover.json"
	// saveDebounce 落盘防抖窗口：距上次落盘不足该时长时合并到定时落盘（有界）。
	saveDebounce = 500 * time.Millisecond
)

// WithFailoverCache 开启本地容灾快照（design-m8 §1）：dir 为快照目录。开启后：
//   - NewClient 首连失败不再报错，返回降级态客户端（transport 后台退避重连，
//     重连成功后自动重放订阅追平）；
//   - 订阅立即以快照最后已知值触发一次回调（配置事件带 FromCache=true）；
//   - 每次推送更新内存缓存并防抖落盘（0600，原子写）。
//
// dir 为空串视为未开启。
func WithFailoverCache(dir string) Option {
	return func(o *options) { o.failoverDir = dir }
}

// fileCacheStore CacheStore 的单文件实现：Save 带简单防抖（500ms 内的多次变更
// 合并到一次落盘），Load/写失败仅记日志，绝不影响在线链路。
type fileCacheStore struct {
	path string

	mu        sync.Mutex
	pending   session.Snapshot // 最近一次 Save 的快照（含未落盘变更）
	dirty     bool             // pending 是否尚未落盘
	lastWrite time.Time        // 上次成功落盘时刻（防抖基准）
	timer     *time.Timer      // 防抖定时器；nil = 无待定落盘
}

// newFileCacheStore 构造指向 {dir}/mininacos-failover.json 的存取器；
// 目录不存在时创建（0700：快照含配置内容，按敏感数据对待），失败仅记日志。
func newFileCacheStore(dir string) *fileCacheStore {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		log.Printf("mininacos: failover cache mkdir %s: %v", dir, err)
	}
	return &fileCacheStore{path: filepath.Join(dir, failoverFile)}
}

// Load 读取快照：无文件返回 false；损坏仅记日志返回 false，不阻断启动（§1.2）。
func (f *fileCacheStore) Load() (session.Snapshot, bool) {
	data, err := os.ReadFile(f.path)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			log.Printf("mininacos: failover cache read %s: %v", f.path, err)
		}
		return session.Snapshot{}, false
	}
	var snap session.Snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		log.Printf("mininacos: failover cache %s corrupted, ignored: %v", f.path, err)
		return session.Snapshot{}, false
	}
	return snap, true
}

// Save 记录最新快照并按防抖策略落盘：距上次落盘超过 saveDebounce 立即写，
// 否则合并到定时落盘（最迟 saveDebounce 内，有界）。
func (f *fileCacheStore) Save(snap session.Snapshot) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pending = snap
	f.dirty = true
	if delay := saveDebounce - time.Since(f.lastWrite); delay > 0 {
		if f.timer == nil { // 已有定时器则沿用，变更自动合并
			f.timer = time.AfterFunc(delay, f.flushOnTimer)
		}
		return
	}
	f.flushLocked()
}

// flushOnTimer 防抖窗口到点：仍有未落盘变更则落盘。
func (f *fileCacheStore) flushOnTimer() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.timer = nil
	if f.dirty {
		f.flushLocked()
	}
}

// Close 落盘防抖窗口内未写的最后变更并停表；Client.Close 时调用。
func (f *fileCacheStore) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.timer != nil {
		f.timer.Stop()
		f.timer = nil
	}
	if f.dirty {
		f.flushLocked()
	}
}

// flushLocked 原子落盘 pending 快照（tmp + rename，0600）；失败仅记日志。
// 调用方须持有 f.mu。
func (f *fileCacheStore) flushLocked() {
	f.lastWrite = time.Now()
	f.dirty = false
	data, err := json.Marshal(f.pending)
	if err != nil {
		log.Printf("mininacos: failover cache marshal: %v", err)
		return
	}
	tmp := f.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		log.Printf("mininacos: failover cache write %s: %v", tmp, err)
		return
	}
	if err := os.Rename(tmp, f.path); err != nil {
		log.Printf("mininacos: failover cache rename %s: %v", f.path, err)
		_ = os.Remove(tmp)
	}
}
