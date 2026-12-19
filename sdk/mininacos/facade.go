package mininacos

// 傻瓜式门面（design-m9 §12/§13）：在 Client/Naming/ConfigAPI 之上叠加包级
// 单例 + 一行式 API，屏蔽"创建 client / listen 回调 / 生命周期"全部细节。
//
//   - Init/Close 管理包级单例（Close 幂等，Close 后可再 Init）；
//   - 内容级 Get/Group 共享一张注册表（归一化坐标 → Holder），同一坐标只
//     load + listen 一次，之后纯内存读、推送原子替换；
//   - LoadAndListen 托管热更新（泛型 Holder）；
//   - Services 服务目录：按服务名订阅一次，Instances/Pick 直接用。
//
// 并发约束：单例指针 atomic 无锁读（内容级 Get/Group 的热路径每次都要取它，
// 互斥锁会把全部配置读取串行化）；facadeMu 只守护 Init/Close 的生命周期切换与
// Close 时注册表整表清理（冷路径）。注册表条目创建用 sync.Map.LoadOrStore
// 防双订阅竞态，条目内读写各自加锁，不经过 facadeMu。

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/trackz11/mini-nacos/sdk/session"
)

var (
	// facadeMu 只守护 Init/Close 的生命周期切换（check-then-act 需要互斥；
	// 进程内各只发生一两次，冷路径）。
	facadeMu sync.Mutex

	// facadeClient 包级单例。读侧 atomic 无锁（Store 提供 happens-before，
	// 读到非 nil 即看到完整初始化的 Client）；写侧仅在持有 facadeMu 时
	// Store/Swap。经典"互斥锁单例"会让热路径每次读单例都抢同一把锁，
	// 高并发下把所有 Get 串行化——单例指针本身不可变，用原子指针即可。
	facadeClient atomic.Pointer[Client]

	// configRegistry 内容级注册表：归一化坐标 → *Holder[string]。
	// 条目首次访问时 load + listen（computeIfAbsent 语义），之后全走内存。
	configRegistry sync.Map
	// serviceRegistry 服务目录注册表：服务名 → *serviceEntry，首次访问才订阅。
	serviceRegistry sync.Map
)

// Init 建立包级单例客户端（进程启动时一次）。重复 Init 返回错误；
// NewClient 失败时错误原样返回且不留下半初始化状态，允许重试。
func Init(addr string, opts ...Option) error {
	facadeMu.Lock()
	defer facadeMu.Unlock()
	if facadeClient.Load() != nil {
		return errors.New("mininacos facade: already initialized; call Close first")
	}
	c, err := NewClient(addr, opts...)
	if err != nil {
		return err
	}
	facadeClient.Store(c)
	return nil
}

// Close 关闭并清空单例：停会话、清空两张注册表（保证 Close 后可干净地再 Init）。
// 未 Init 时为空操作；幂等。
func Close() {
	facadeMu.Lock()
	c := facadeClient.Swap(nil)
	facadeMu.Unlock()
	if c == nil {
		return
	}
	clearRegistry(&configRegistry)
	clearRegistry(&serviceRegistry)
	_ = c.Close()
}

// FacadeClient 逃生舱：返回底层 Client 走进阶 API；未 Init（或已 Close）返回 nil。
// 无锁读——这是内容级 Get/Group 的热路径入口。
func FacadeClient() *Client {
	return facadeClient.Load()
}

// clearRegistry 清空注册表（Close 时调用，条目随旧 Client 一并废弃）。
func clearRegistry(m *sync.Map) {
	m.Range(func(key, _ any) bool {
		m.Delete(key)
		return true
	})
}

// Holder 某条配置的最新值持有者：atomic.Pointer 整体替换（copy-on-write），
// 读侧无锁，拿到的永远是完整一致的快照（design-m9 §12.2，T 按不可变设计）。
type Holder[T any] struct {
	v atomic.Pointer[T]
}

// Get 返回当前值快照；首次成功加载前返回 T 零值（对应 Java 的 null）。
func (h *Holder[T]) Get() T {
	if p := h.v.Load(); p != nil {
		return *p
	}
	var zero T
	return zero
}

// GetOrDefault 返回当前值快照；未加载时返回 def，用于消除
// "零值 = 未发布还是内容就是空" 的歧义（对应 Java getOrDefault）。
func (h *Holder[T]) GetOrDefault(def T) T {
	if p := h.v.Load(); p != nil {
		return *p
	}
	return def
}

// Loaded 报告是否完成过一次成功加载。Go 零值无法与 null 区分，补这个。
func (h *Holder[T]) Loaded() bool { return h.v.Load() != nil }

// store 整体替换当前值（推送/初值到达且解码成功后调用）。
func (h *Holder[T]) store(v T) { h.v.Store(&v) }

// coordKey 归一化后的内容坐标，注册表 key。
type coordKey struct{ namespace, group, dataID string }

// normalizeCoord 归一化坐标：空 namespace → Init 配置值、空 group → DEFAULT_GROUP，
// 保证 Get("id") 与 GetConfig("public","DEFAULT_GROUP","id") 命中同一注册表条目（§12.6）。
func normalizeCoord(c *Client, namespace, group string) (string, string) {
	if namespace == "" {
		namespace = c.opts.namespace
	}
	if group == "" {
		group = session.DefaultGroup
	}
	return namespace, group
}

// identity 内容级 Get 的恒等解码：String 整体替换，无解码环节，天然不可变。
func identity(s string) (string, error) { return s, nil }

// Get 等价 GetConfig("", "", dataID)：默认坐标取配置内容。
func Get(dataID string) string { return GetConfig("", "", dataID) }

// GetConfig 按坐标取配置内容：首次访问同步 HTTP 拉初值并挂监听，之后 O(1)
// 内存读，推送到达自动原子替换（§12.5）。未发布/服务端暂不可达是常态，
// 返回空串不报错（等推送兜底）；空串歧义用 Group(ns, group).Holder(dataID)
// 拿 Holder 消歧。未 Init（或已 Close）时也返回空串。首次加载进行中时
// 并发读可能短暂拿到零值，随后自动变为最新值。
func GetConfig(namespace, group, dataID string) string {
	h, err := contentHolder(namespace, group, dataID)
	if err != nil {
		logf("get %s/%s/%s unavailable: %v", namespace, group, dataID, err)
		return ""
	}
	return h.Get()
}

// contentHolder 返回归一化坐标对应的内容 Holder：注册表幂等复用，同一坐标
// 只 load + listen 一次。LoadOrStore 输了的并发调用直接复用赢家条目；
// 赢得占位的调用负责挂载，失败时清理占位再返回错误（下次访问可重试）。
func contentHolder(namespace, group, dataID string) (*Holder[string], error) {
	c := FacadeClient()
	if c == nil {
		return nil, errors.New("mininacos facade: not initialized; call Init first")
	}
	ns, g := normalizeCoord(c, namespace, group)
	key := coordKey{ns, g, dataID}
	if v, ok := configRegistry.Load(key); ok {
		return v.(*Holder[string]), nil
	}
	h := &Holder[string]{}
	actual, loaded := configRegistry.LoadOrStore(key, h)
	if loaded {
		return actual.(*Holder[string]), nil
	}
	if err := listenConfig(c, ns, g, dataID, identity, h); err != nil {
		configRegistry.Delete(key)
		return nil, err
	}
	return h, nil
}

// listenConfig 按 §12.3 顺序挂载一条配置的取值链路（初值 + 监听 + 原子替换）：
//  1. 先 HTTP 拉初值：NotFound/网络错记日志不视为错误（配置未发布是常态，
//     等推送/快照兜底）；拉到且解码成功 → 置初值；
//  2. 再挂监听：发送失败原样返回 error，由调用方决定是否重试；
//  3. 推送到达 → 解码成功原子替换 / 解码失败 log 保留旧值（坏配置不清空线上值）。
func listenConfig[T any](c *Client, namespace, group, dataID string, decode func(string) (T, error), h *Holder[T]) error {
	if cfg, err := c.Config().Get(context.Background(), namespace, group, dataID); err != nil {
		logf("load %s/%s/%s failed (等推送兜底): %v", namespace, group, dataID, err)
	} else if v, err := decode(cfg.Content); err != nil {
		logf("decode initial %s/%s/%s failed, keep zero value: %v", namespace, group, dataID, err)
	} else {
		h.store(v)
	}
	return c.Config().Listen(namespace, group, dataID, func(e ContentEvent) {
		v, err := decode(e.Content)
		if err != nil {
			logf("decode push %s/%s/%s failed, keep old value: %v", namespace, group, dataID, err)
			return
		}
		h.store(v)
	})
}

// LoadAndListen 托管热更新（默认坐标版）：等价 LoadAndListenConfig("", "", dataID, decode)。
func LoadAndListen[T any](dataID string, decode func(string) (T, error)) (*Holder[T], error) {
	return LoadAndListenConfig("", "", dataID, decode)
}

// LoadAndListenConfig 托管热更新：拉初值 + 挂监听，业务拿 Holder 任意时刻读最新快照。
// 每次调用得到独立 Holder（同坐标重复调用会重复挂监听；session 语义为同一
// dataId 只保留一个回调，故与内容级 Get 混用同一坐标时后挂者接管更新——
// 建议同一坐标固定一种入口）。
func LoadAndListenConfig[T any](namespace, group, dataID string, decode func(string) (T, error)) (*Holder[T], error) {
	c := FacadeClient()
	if c == nil {
		return nil, errors.New("mininacos facade: not initialized; call Init first")
	}
	ns, g := normalizeCoord(c, namespace, group)
	h := &Holder[T]{}
	if err := listenConfig(c, ns, g, dataID, decode, h); err != nil {
		return nil, err
	}
	return h, nil
}

// ConfigGroup 分组门面：固定 (namespace, group) 后按 dataID 取内容（§12.5）。
// 无额外状态，全部转调内容级注册表——与 Get/GetConfig 命中同一条目。
type ConfigGroup struct {
	namespace string
	group     string
}

// Group 返回指定坐标的分组门面；空参按 GetConfig 规则归一化。
func Group(namespace, group string) *ConfigGroup {
	if c := FacadeClient(); c != nil {
		namespace, group = normalizeCoord(c, namespace, group)
	}
	return &ConfigGroup{namespace: namespace, group: group}
}

// Get 等价 GetConfig(g.namespace, g.group, dataID)。
func (g *ConfigGroup) Get(dataID string) string {
	return GetConfig(g.namespace, g.group, dataID)
}

// Holder 返回该配置的底层 Holder（需要感知 Loaded/默认值时用）。
func (g *ConfigGroup) Holder(dataID string) (*Holder[string], error) {
	return contentHolder(g.namespace, g.group, dataID)
}

// serviceEntry 一个服务的订阅条目：picker 供 Pick（策略/健康过滤/失败冷却），
// insts 供 Instances 返回最近推送快照。
type serviceEntry struct {
	mu     sync.Mutex
	picker *Picker
	insts  []Instance
}

// setPicker 记录 Subscribe 返回的选择器。
func (e *serviceEntry) setPicker(p *Picker) {
	e.mu.Lock()
	e.picker = p
	e.mu.Unlock()
}

// setInsts 整体替换实例快照（回调线程调用）。
func (e *serviceEntry) setInsts(insts []Instance) {
	e.mu.Lock()
	e.insts = insts
	e.mu.Unlock()
}

// ServiceDirectory 服务目录（§12.6，与内容级门面对称的 Naming 傻瓜层）：
// 按服务名直接拿实例列表/挑实例，SDK 内部订阅一次并持续维护，实例增删、
// 健康翻转、权重热调自动反映到后续调用。namespace 固定跟随 Init 配置
// （跨命名空间 = 每个 namespace 各 Init 一个 client）。
type ServiceDirectory struct{}

// Services 返回服务目录门面。
func Services() *ServiceDirectory { return &ServiceDirectory{} }

// entryOf 返回服务名对应条目：首次访问才订阅（LoadOrStore 防双订阅竞态，
// 失败时清理占位，下次调用可重试）。
func (d *ServiceDirectory) entryOf(serviceName string) *serviceEntry {
	if v, ok := serviceRegistry.Load(serviceName); ok {
		return v.(*serviceEntry)
	}
	c := FacadeClient()
	if c == nil {
		return nil
	}
	e := &serviceEntry{}
	actual, loaded := serviceRegistry.LoadOrStore(serviceName, e)
	if loaded {
		return actual.(*serviceEntry)
	}
	picker, err := c.Naming().Subscribe(context.Background(), serviceName, func(insts []Instance) {
		list := make([]Instance, len(insts)) // 拷贝，隔离会话层内部缓存
		copy(list, insts)
		e.setInsts(list)
	})
	if err != nil {
		serviceRegistry.Delete(serviceName)
		logf("subscribe service %s failed: %v", serviceName, err)
		return nil
	}
	e.setPicker(picker)
	return e
}

// Instances 返回当前实例列表快照（拷贝）；首批推送前为空。未 Init 时返回 nil。
func (d *ServiceDirectory) Instances(serviceName string) []Instance {
	e := d.entryOf(serviceName)
	if e == nil {
		return nil
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]Instance, len(e.insts))
	copy(out, e.insts)
	return out
}

// Pick 按策略挑一个健康实例（继承 Picker 的健康过滤与失败冷却语义）；
// 无可用实例时 ok=false。
func (d *ServiceDirectory) Pick(serviceName string) (Instance, bool) {
	e := d.entryOf(serviceName)
	if e == nil {
		return Instance{}, false
	}
	e.mu.Lock()
	p := e.picker
	e.mu.Unlock()
	if p == nil {
		return Instance{}, false
	}
	return p.Pick()
}
