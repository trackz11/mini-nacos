// Package configsvc 实现配置中心（design-m2 §5）：配置树全内存，
// 写操作经 Command → 一致性层；「日志即存储」，重启由 WAL 重放重建。
// 配置树 map 只允许本包访问——存储后端可替换性的预留缝（design-m2 §5.3）。
package configsvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/notify"
)

// Key 配置唯一标识；Group 缺省由 HTTP 层补 DEFAULT_GROUP。
type Key struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	DataID    string `json:"dataId"`
}

func (k Key) String() string { return k.Namespace + "#" + k.Group + "#" + k.DataID }

// Config 一条配置。Digest 为内容指纹（SHA-256 hex，仅用于变更检测，非安全用途——
// 弱哈希按安全约束禁用）；Digest/UpdatedAt 在 Propose 侧生成，Apply 不读时钟（§10）。
// Gray 为灰度版本（M3，design-m3 §7）：nil = 无灰度。
type Config struct {
	Namespace string      `json:"namespace"`
	Group     string      `json:"group"`
	DataID    string      `json:"dataId"`
	Content   string      `json:"content"`
	Digest    string      `json:"digest"`
	Format    string      `json:"format"`
	UpdatedAt time.Time   `json:"updatedAt"`
	Gray      *GrayConfig `json:"gray,omitempty"`
}

// GrayConfig 灰度版本：仅白名单内 IP 的订阅连接收到 beta 内容。
type GrayConfig struct {
	Content   string   `json:"content"`
	Digest    string   `json:"digest"`
	Whitelist []string `json:"whitelist"`
}

// 命令 payload。

type PublishPayload struct {
	Config Config `json:"config"`
}

type DeletePayload struct {
	Key       Key       `json:"key"`
	DeletedAt time.Time `json:"deletedAt"` // Propose 侧生成，Apply 不读时钟（§10）
}

// M3 灰度命令 payload（design-m3 §7）。

type PublishBetaPayload struct {
	Key       Key      `json:"key"`
	Content   string   `json:"content"`
	Digest    string   `json:"digest"`
	Whitelist []string `json:"whitelist"`
}

type BetaKeyPayload struct {
	Key       Key       `json:"key"`
	UpdatedAt time.Time `json:"updatedAt"` // Propose 侧生成，Apply 不读时钟（§10）
}

// ---------- 变更历史与回滚 ----------

// maxHistoryPerKey 每个 Key 保留的历史条数上限，超出裁掉最旧。
const maxHistoryPerKey = 50

// HistoryEntry 一条配置变更历史；Version 由状态机在 Apply 内分配（全局单调递增，
// 重放确定：Apply 不读时钟，UpdatedAt 取自 payload）。
type HistoryEntry struct {
	Version   uint64    `json:"version"`
	Type      string    `json:"type"` // "publish" | "delete"
	Content   string    `json:"content"`
	Digest    string    `json:"digest"`
	Format    string    `json:"format"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// ConfigChangedEvent 只带 digest 不带内容，网关推送时再取全量（§5.2）。
type ConfigChangedEvent struct {
	Namespace string
	Group     string
	DataID    string
	Digest    string
}

var (
	ErrConfigNotFound        = errors.New("config not found")
	ErrNoGray                = errors.New("no gray release for config")
	ErrHistoryNotFound       = errors.New("history entry not found")
	ErrInvalidRollbackTarget = errors.New("invalid rollback target")
)

// Service 配置中心门面：实现 consensus.StateMachine 与重放抑制钩子。
type Service struct {
	cons        consensus.Consensus
	mu          sync.RWMutex
	configs     map[string]*Config        // key = Key.String()
	history     map[string][]HistoryEntry // key = Key.String()，切片按 Version 升序
	histVersion uint64                    // 全局历史版本号，仅在 Apply 路径内递增（不读墙钟）
	replaying   atomic.Bool
	notifier    *notify.Notifier[ConfigChangedEvent]
	log         *slog.Logger
}

func New(logger *slog.Logger) *Service {
	return &Service{
		configs:  map[string]*Config{},
		history:  map[string][]HistoryEntry{},
		notifier: notify.New[ConfigChangedEvent](logger),
		log:      logger,
	}
}

// BindConsensus 绑定一致性实现（与 naming 同模式：装配顺序需要先建状态机）。
func (s *Service) BindConsensus(cons consensus.Consensus) {
	if s.cons == nil {
		s.cons = cons
	}
}

// BeginReplay/EndReplay 供 Router 在 WAL 重放期间转发：副作用照常、事件抑制。
func (s *Service) BeginReplay() { s.replaying.Store(true) }
func (s *Service) EndReplay()   { s.replaying.Store(false) }

// PublishInput 发布入参；namespace/group 缺省值由 HTTP 层补齐。
type PublishInput struct {
	Namespace string
	Group     string
	DataID    string
	Content   string
	Format    string
}

// Publish 计算指纹与时间戳后提交命令（重复发布相同内容由 Apply 幂等为 no-op）。
func (s *Service) Publish(ctx context.Context, in PublishInput) error {
	cfg := Config{
		Namespace: in.Namespace,
		Group:     in.Group,
		DataID:    in.DataID,
		Content:   in.Content,
		Digest:    digestHex(in.Content),
		Format:    in.Format,
		UpdatedAt: time.Now(),
	}
	cmd, err := consensus.NewCommand(consensus.CmdPublishConfig, PublishPayload{Config: cfg})
	if err != nil {
		return err
	}
	if s.cons == nil {
		return errors.New("configsvc: consensus not bound yet")
	}
	return s.cons.Propose(ctx, cmd)
}

// Delete 删除配置；不存在返回 ErrConfigNotFound。
func (s *Service) Delete(ctx context.Context, key Key) error {
	if _, err := s.Get(key.Namespace, key.Group, key.DataID); err != nil {
		return err
	}
	cmd, err := consensus.NewCommand(consensus.CmdDeleteConfig, DeletePayload{Key: key, DeletedAt: time.Now()})
	if err != nil {
		return err
	}
	if s.cons == nil {
		return errors.New("configsvc: consensus not bound yet")
	}
	return s.cons.Propose(ctx, cmd)
}

// Get 返回配置拷贝；不存在返回 ErrConfigNotFound。
func (s *Service) Get(ns, group, dataID string) (Config, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	cfg, ok := s.configs[Key{ns, group, dataID}.String()]
	if !ok {
		return Config{}, ErrConfigNotFound
	}
	return *cfg, nil
}

// List 返回按 Key 排序的分页（offset 越界返回空切片；limit<=0 不限制）。
func (s *Service) List(ns string, offset, limit int) ([]Key, int) {
	s.mu.RLock()
	keys := make([]Key, 0, len(s.configs))
	for _, cfg := range s.configs {
		if cfg.Namespace == ns {
			keys = append(keys, Key{cfg.Namespace, cfg.Group, cfg.DataID})
		}
	}
	s.mu.RUnlock()
	sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
	total := len(keys)
	if offset < 0 {
		offset = 0
	}
	if offset >= total {
		return []Key{}, total
	}
	end := total
	if limit > 0 && offset+limit < total {
		end = offset + limit
	}
	return keys[offset:end], total
}

// Subscribe 订阅配置变更事件（WS 网关）。
func (s *Service) Subscribe(fn func(ConfigChangedEvent)) {
	s.notifier.Subscribe(fn)
}

// History 返回配置变更历史拷贝，按新→旧排序；配置不存在且无历史时返回 ErrConfigNotFound。
func (s *Service) History(ns, group, dataID string) ([]HistoryEntry, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	keyStr := Key{ns, group, dataID}.String()
	_, ok := s.configs[keyStr]
	entries, hasHist := s.history[keyStr]
	if !ok && !hasHist {
		return nil, ErrConfigNotFound
	}
	out := make([]HistoryEntry, 0, len(entries))
	for i := len(entries) - 1; i >= 0; i-- { // 存储升序，返回倒序
		out = append(out, entries[i])
	}
	return out, nil
}

// Rollback 回滚到指定历史版本：即以旧内容做一次普通发布，目标与当前内容一致时
// 由 Apply 的 digest 幂等保证为成功 no-op；delete 条目不可作为回滚目标。
func (s *Service) Rollback(ctx context.Context, key Key, version uint64) error {
	s.mu.RLock()
	var e HistoryEntry
	found := false
	for _, h := range s.history[key.String()] { // 查找在锁内完成，Publish 在锁外
		if h.Version == version {
			e, found = h, true
			break
		}
	}
	s.mu.RUnlock()
	if !found {
		return ErrHistoryNotFound
	}
	if e.Type != "publish" {
		return ErrInvalidRollbackTarget
	}
	return s.Publish(ctx, PublishInput{
		Namespace: key.Namespace, Group: key.Group, DataID: key.DataID,
		Content: e.Content, Format: e.Format,
	})
}

// Count 返回当前配置总数。
func (s *Service) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.configs)
}

// ---------- 灰度发布门面（M3，design-m3 §7） ----------

// PublishBeta 发布/更新 beta 灰度版本（配置必须已存在）。
func (s *Service) PublishBeta(ctx context.Context, key Key, content string, whitelist []string) error {
	if _, err := s.Get(key.Namespace, key.Group, key.DataID); err != nil {
		return err
	}
	payload := PublishBetaPayload{
		Key: key, Content: content, Digest: digestHex(content),
		Whitelist: normalizeIPs(whitelist),
	}
	cmd, err := consensus.NewCommand(consensus.CmdPublishBeta, payload)
	if err != nil {
		return err
	}
	if s.cons == nil {
		return errors.New("configsvc: consensus not bound yet")
	}
	return s.cons.Propose(ctx, cmd)
}

// BetaRelease beta 转正：正式版 ← beta，全量生效。
func (s *Service) BetaRelease(ctx context.Context, key Key) error {
	cfg, err := s.Get(key.Namespace, key.Group, key.DataID)
	if err != nil {
		return err
	}
	if cfg.Gray == nil {
		return ErrNoGray
	}
	cmd, err := consensus.NewCommand(consensus.CmdBetaRelease, BetaKeyPayload{Key: key, UpdatedAt: time.Now()})
	if err != nil {
		return err
	}
	return s.cons.Propose(ctx, cmd)
}

// BetaAbandon 放弃 beta：白名单订阅者推回正式版。
func (s *Service) BetaAbandon(ctx context.Context, key Key) error {
	cfg, err := s.Get(key.Namespace, key.Group, key.DataID)
	if err != nil {
		return err
	}
	if cfg.Gray == nil {
		return ErrNoGray
	}
	cmd, err := consensus.NewCommand(consensus.CmdBetaAbandon, BetaKeyPayload{Key: key})
	if err != nil {
		return err
	}
	return s.cons.Propose(ctx, cmd)
}

// EffectiveFor 返回指定来源 IP 应得的版本（灰度判定归调用方，本方法纯函数）。
func EffectiveFor(cfg Config, remoteIP string) (content, digest string) {
	if cfg.Gray != nil && containsIP(cfg.Gray.Whitelist, remoteIP) {
		return cfg.Gray.Content, cfg.Gray.Digest
	}
	return cfg.Content, cfg.Digest
}

func containsIP(ips []string, ip string) bool {
	for _, v := range ips {
		if v == ip {
			return true
		}
	}
	return false
}

func normalizeIPs(in []string) []string {
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}

// Apply 实现 consensus.StateMachine：按 §5.2 幂等矩阵执行（含 M3 灰度命令）。
func (s *Service) Apply(cmd consensus.Command) error {
	switch cmd.Type {
	case consensus.CmdPublishConfig:
		var p PublishPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyPublish(p.Config)
		return nil
	case consensus.CmdDeleteConfig:
		var p DeletePayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyDelete(p)
		return nil
	case consensus.CmdPublishBeta:
		var p PublishBetaPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyPublishBeta(p)
		return nil
	case consensus.CmdBetaRelease:
		var p BetaKeyPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyBetaRelease(p)
		return nil
	case consensus.CmdBetaAbandon:
		var p BetaKeyPayload
		if err := consensus.DecodePayload(cmd, &p); err != nil {
			return err
		}
		s.applyBetaAbandon(p.Key)
		return nil
	default:
		return fmt.Errorf("configsvc: unknown command type %q", cmd.Type)
	}
}

// applyPublish：不存在→插入；存在且 digest 相同→no-op（防抖关键）；否则覆盖。
// 仅真实变化记历史、发事件。
func (s *Service) applyPublish(cfg Config) {
	key := Key{cfg.Namespace, cfg.Group, cfg.DataID}.String()
	changed := false
	s.mu.Lock()
	old, ok := s.configs[key]
	if !ok || old.Digest != cfg.Digest {
		c := cfg
		s.configs[key] = &c
		changed = true
		s.histVersion++
		s.appendHistoryLocked(key, HistoryEntry{
			Version: s.histVersion, Type: "publish",
			Content: cfg.Content, Digest: cfg.Digest, Format: cfg.Format, UpdatedAt: cfg.UpdatedAt,
		})
	}
	s.mu.Unlock()
	if changed && !s.replaying.Load() {
		s.notifier.Publish(ConfigChangedEvent{
			Namespace: cfg.Namespace, Group: cfg.Group, DataID: cfg.DataID, Digest: cfg.Digest,
		})
	}
}

// applyDelete：真实删除才记历史；重放/重复删除为 no-op。
func (s *Service) applyDelete(p DeletePayload) {
	key := p.Key
	deleted := false
	s.mu.Lock()
	if _, ok := s.configs[key.String()]; ok {
		delete(s.configs, key.String())
		deleted = true
		s.histVersion++
		s.appendHistoryLocked(key.String(), HistoryEntry{
			Version: s.histVersion, Type: "delete", UpdatedAt: p.DeletedAt,
		})
	}
	s.mu.Unlock()
	if deleted && !s.replaying.Load() {
		s.notifier.Publish(ConfigChangedEvent{
			Namespace: key.Namespace, Group: key.Group, DataID: key.DataID, Digest: "",
		})
	}
}

// appendHistoryLocked 追加一条历史，超过上限时从头部裁掉最旧（持有 s.mu 写锁时调用）。
func (s *Service) appendHistoryLocked(keyStr string, e HistoryEntry) {
	s.history[keyStr] = append(s.history[keyStr], e)
	if len(s.history[keyStr]) > maxHistoryPerKey {
		s.history[keyStr] = s.history[keyStr][1:]
	}
}

// ---------- 灰度 Apply（design-m3 §7 矩阵） ----------

func (s *Service) applyPublishBeta(p PublishBetaPayload) {
	changed := false
	s.mu.Lock()
	if cfg, ok := s.configs[p.Key.String()]; ok {
		g := cfg.Gray
		if g == nil || g.Digest != p.Digest || !equalIPs(g.Whitelist, p.Whitelist) {
			clone := *cfg
			clone.Gray = &GrayConfig{Content: p.Content, Digest: p.Digest, Whitelist: p.Whitelist}
			s.configs[p.Key.String()] = &clone
			changed = true
		}
	}
	s.mu.Unlock()
	if changed && !s.replaying.Load() {
		s.notifyChanged(p.Key)
	}
}

func (s *Service) applyBetaRelease(p BetaKeyPayload) {
	changed := false
	s.mu.Lock()
	if cfg, ok := s.configs[p.Key.String()]; ok && cfg.Gray != nil {
		clone := *cfg
		clone.Content, clone.Digest = cfg.Gray.Content, cfg.Gray.Digest
		clone.UpdatedAt = p.UpdatedAt
		clone.Gray = nil
		s.configs[p.Key.String()] = &clone
		changed = true
	}
	s.mu.Unlock()
	if changed && !s.replaying.Load() {
		s.notifyChanged(p.Key)
	}
}

func (s *Service) applyBetaAbandon(key Key) {
	changed := false
	s.mu.Lock()
	if cfg, ok := s.configs[key.String()]; ok && cfg.Gray != nil {
		clone := *cfg
		clone.Gray = nil
		s.configs[key.String()] = &clone
		changed = true
	}
	s.mu.Unlock()
	if changed && !s.replaying.Load() {
		s.notifyChanged(key)
	}
}

func (s *Service) notifyChanged(key Key) {
	digest := ""
	s.mu.RLock()
	if cfg, ok := s.configs[key.String()]; ok {
		digest = cfg.Digest
	}
	s.mu.RUnlock()
	s.notifier.Publish(ConfigChangedEvent{
		Namespace: key.Namespace, Group: key.Group, DataID: key.DataID, Digest: digest,
	})
}

func equalIPs(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	am := map[string]int{}
	for _, v := range a {
		am[v]++
	}
	for _, v := range b {
		am[v]--
	}
	for _, n := range am {
		if n != 0 {
			return false
		}
	}
	return true
}

// ---------- 快照（M3 聚合快照的配置分片） ----------

// historyKeyEntries 单个 Key 的历史分片（快照内按 Key 排序保证字节稳定）。
type historyKeyEntries struct {
	Key     string         `json:"key"`
	Entries []HistoryEntry `json:"entries"`
}

// snapshotV2 快照 v2：配置 + 历史 + 全局历史版本号（v1 纯 []Config 数组仍可恢复）。
type snapshotV2 struct {
	Configs []Config            `json:"configs"`
	History []historyKeyEntries `json:"history"`
	Version uint64              `json:"version"`
}

// SnapshotData 快照导出：全部配置（含灰度）+ 变更历史，按 Key 排序保证字节稳定。
func (s *Service) SnapshotData() ([]byte, error) {
	s.mu.RLock()
	out := make([]Config, 0, len(s.configs))
	for _, c := range s.configs {
		out = append(out, *c)
	}
	hist := make([]historyKeyEntries, 0, len(s.history))
	for k, entries := range s.history {
		hist = append(hist, historyKeyEntries{Key: k, Entries: append([]HistoryEntry(nil), entries...)})
	}
	version := s.histVersion
	s.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return (Key{out[i].Namespace, out[i].Group, out[i].DataID}).String() <
			(Key{out[j].Namespace, out[j].Group, out[j].DataID}).String()
	})
	sort.Slice(hist, func(i, j int) bool { return hist[i].Key < hist[j].Key })
	return json.Marshal(snapshotV2{Configs: out, History: hist, Version: version})
}

// RestoreData 快照恢复：清空后重建（不发事件）。兼容 v1 旧格式——
// 首字节为 '[' 的纯 []Config 数组（无历史，histVersion 归零），否则按 v2 完整恢复。
func (s *Service) RestoreData(data []byte) error {
	var snap snapshotV2
	if len(data) > 0 && data[0] == '[' {
		if err := json.Unmarshal(data, &snap.Configs); err != nil {
			return err
		}
	} else if err := json.Unmarshal(data, &snap); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.configs = map[string]*Config{}
	s.history = map[string][]HistoryEntry{}
	s.histVersion = snap.Version // v1 旧格式无历史：Version 为零值，历史从零重建
	for i := range snap.Configs {
		c := snap.Configs[i]
		s.configs[(Key{c.Namespace, c.Group, c.DataID}).String()] = &c
	}
	for _, h := range snap.History {
		if len(h.Entries) > 0 {
			s.history[h.Key] = append([]HistoryEntry(nil), h.Entries...)
		}
	}
	return nil
}

func digestHex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// DigestOf 计算内容的 SHA-256 指纹（导入流程判重用，design-m5 §2.2）。
func DigestOf(content string) string { return digestHex(content) }
