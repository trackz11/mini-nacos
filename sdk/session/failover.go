// failover.go 实现会话层的本地容灾快照（design-m8 §1）：
// 开启时缓存推送内容并可持久化为「最后已知值」，服务端全挂/进程重启后仍可兜底；
// 未开启（cache == nil）时本文件全部路径均为空操作，行为与现状完全一致。
package session

import (
	"errors"
	"time"

	"github.com/trackz11/mini-nacos/sdk/transport"
)

// CacheStore 容灾快照存取契约：实现负责持久化与加载（design-m8 §1.2）。
type CacheStore interface {
	// Load 读取快照；无文件/损坏 → false（损坏仅记日志，不阻断启动）。
	Load() (Snapshot, bool)
	// Save 落盘快照；失败仅记日志（容灾路径不允许影响在线链路）。
	Save(Snapshot)
}

// CachedConfig 快照中的一条配置（最后已知内容）。
type CachedConfig struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	DataID    string `json:"dataId"`
	Digest    string `json:"digest"`
	Content   string `json:"content"`
}

// CachedService 快照中的一个服务（最后已知实例列表，含健康位）。
type CachedService struct {
	Namespace   string     `json:"namespace"`
	ServiceName string     `json:"serviceName"`
	Instances   []Instance `json:"instances"`
}

// Snapshot 本地容灾快照（最后已知值）。
type Snapshot struct {
	SavedAt  time.Time       `json:"savedAt"`
	Configs  []CachedConfig  `json:"configs"`
	Services []CachedService `json:"services"`
}

// Option 定制 Session。
type Option func(*sessionOptions)

type sessionOptions struct {
	cache    CacheStore
	pushHook func(ContentEvent)
}

// WithCacheStore 开启内容缓存并挂接容灾快照存取（design-m8 §1）。
// 开启后配置订阅额外保留全量内容（省内存的默认不变），推送更新缓存并落盘，
// New 时加载快照播种，Subscribe 立即以最后已知值触发一次回调。
func WithCacheStore(cs CacheStore) Option {
	return func(o *sessionOptions) { o.cache = cs }
}

// seedSnapshot 把快照播种进内存缓存（design-m8 §1.2）：configSubs 不预建（还没订阅），
// 配置内容留在 contentCache 等 SubscribeConfig 时触发回调；服务实例直接进
// serviceCache 等 SubscribeService 时触发回调。
func (s *Session) seedSnapshot(snap Snapshot) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range snap.Configs {
		s.contentCache[dataKey{c.Namespace, c.Group, c.DataID}] = c
	}
	for _, svc := range snap.Services {
		insts := svc.Instances
		if insts == nil {
			insts = []Instance{}
		}
		s.serviceCache[serviceKey{svc.Namespace, svc.ServiceName}] = insts
	}
}

// buildSnapshot 汇总当前内容缓存为一份快照。
func (s *Session) buildSnapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := Snapshot{SavedAt: time.Now()}
	for _, c := range s.contentCache {
		snap.Configs = append(snap.Configs, c)
	}
	for k, insts := range s.serviceCache {
		snap.Services = append(snap.Services, CachedService{
			Namespace: k.Namespace, ServiceName: k.ServiceName, Instances: insts,
		})
	}
	return snap
}

// persistCache 容灾开启时把当前内存缓存交给 CacheStore 落盘（design-m8 §1.2）。
// 同步调用但实现须自行防抖/记日志，绝不影响在线链路；未开启时为空操作。
func (s *Session) persistCache() {
	if s.cache == nil {
		return
	}
	s.cache.Save(s.buildSnapshot())
}

// sendSubscribe 发送订阅帧。容灾开启（cache != nil）时，除传输已关闭外的发送失败
// （降级态未连接、连接瞬断）不视为订阅失败：订阅已登记入表，重连成功后由
// replayAll 重放兜底（design-m8 §1.2）。未开启容灾时原样透传错误，行为不变。
func (s *Session) sendSubscribe(m transport.Message) error {
	err := s.tp.Send(m)
	if err != nil && s.cache != nil && !errors.Is(err, transport.ErrClosed) {
		return nil
	}
	return err
}
