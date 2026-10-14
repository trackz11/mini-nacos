// Package configsvc 实现配置中心（design-m2 §5）：配置树全内存，
// 写操作经 Command → 一致性层；「日志即存储」，重启由 WAL 重放重建。
// 配置树 map 只允许本包访问——存储后端可替换性的预留缝（design-m2 §5.3）。
package configsvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zelinw/mini-nacos/internal/consensus"
	"github.com/zelinw/mini-nacos/internal/notify"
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
type Config struct {
	Namespace string    `json:"namespace"`
	Group     string    `json:"group"`
	DataID    string    `json:"dataId"`
	Content   string    `json:"content"`
	Digest    string    `json:"digest"`
	Format    string    `json:"format"`
	UpdatedAt time.Time `json:"updatedAt"`
}

// 命令 payload。

type PublishPayload struct {
	Config Config `json:"config"`
}

type DeletePayload struct {
	Key Key `json:"key"`
}

// ConfigChangedEvent 只带 digest 不带内容，网关推送时再取全量（§5.2）。
type ConfigChangedEvent struct {
	Namespace string
	Group     string
	DataID    string
	Digest    string
}

var ErrConfigNotFound = errors.New("config not found")

// Service 配置中心门面：实现 consensus.StateMachine 与重放抑制钩子。
type Service struct {
	cons      consensus.Consensus
	mu        sync.RWMutex
	configs   map[string]*Config // key = Key.String()
	replaying atomic.Bool
	notifier  *notify.Notifier[ConfigChangedEvent]
	log       *slog.Logger
}

func New(logger *slog.Logger) *Service {
	return &Service{
		configs:  map[string]*Config{},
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
	cmd, err := consensus.NewCommand(consensus.CmdDeleteConfig, DeletePayload{Key: key})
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

// Apply 实现 consensus.StateMachine：按 §5.2 幂等矩阵执行。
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
		s.applyDelete(p.Key)
		return nil
	default:
		return fmt.Errorf("configsvc: unknown command type %q", cmd.Type)
	}
}

// applyPublish：不存在→插入；存在且 digest 相同→no-op（防抖关键）；否则覆盖。仅真实变化发事件。
func (s *Service) applyPublish(cfg Config) {
	key := Key{cfg.Namespace, cfg.Group, cfg.DataID}.String()
	changed := false
	s.mu.Lock()
	old, ok := s.configs[key]
	if !ok || old.Digest != cfg.Digest {
		c := cfg
		s.configs[key] = &c
		changed = true
	}
	s.mu.Unlock()
	if changed && !s.replaying.Load() {
		s.notifier.Publish(ConfigChangedEvent{
			Namespace: cfg.Namespace, Group: cfg.Group, DataID: cfg.DataID, Digest: cfg.Digest,
		})
	}
}

func (s *Service) applyDelete(key Key) {
	deleted := false
	s.mu.Lock()
	if _, ok := s.configs[key.String()]; ok {
		delete(s.configs, key.String())
		deleted = true
	}
	s.mu.Unlock()
	if deleted && !s.replaying.Load() {
		s.notifier.Publish(ConfigChangedEvent{
			Namespace: key.Namespace, Group: key.Group, DataID: key.DataID, Digest: "",
		})
	}
}

func digestHex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
