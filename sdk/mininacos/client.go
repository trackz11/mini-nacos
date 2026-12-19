// Package mininacos 是 mini-nacos 的 Go 客户端门面：注册/自动心跳、服务订阅与
// 客户端负载均衡、配置 Get/Listen 热更新（design-m2 §8.3）。
// 只依赖公开 HTTP/WS 协议，不 import internal/**。
package mininacos

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/trackz11/mini-nacos/sdk/session"
	"github.com/trackz11/mini-nacos/sdk/transport"
)

// ContentEvent 配置变更事件。
type ContentEvent = session.ContentEvent

// Instance 服务实例（与服务端 REST DTO 同形）。
type Instance = session.Instance

// PickerStrategy Pick 的负载均衡策略。
type PickerStrategy int

const (
	// PickerRoundRobin 平滑加权轮询（默认，nginx 风格 smooth WRR）。
	PickerRoundRobin PickerStrategy = iota
	// PickerRandom 加权随机。
	PickerRandom
)

const (
	// DefaultNamespace 未显式指定 namespace 时的缺省值。
	DefaultNamespace = "public"
	// DefaultHeartbeatInterval 注册后的心跳周期缺省值。
	DefaultHeartbeatInterval = 5 * time.Second
	// DefaultBackoffMin/Max WS 重连退避缺省区间。
	DefaultBackoffMin = time.Second
	DefaultBackoffMax = 30 * time.Second
	// closeDeadline Close 时注销全部已注册实例的总时限。
	closeDeadline = 500 * time.Millisecond
)

type options struct {
	namespace   string
	heartbeat   time.Duration
	backoffMin  time.Duration
	backoffMax  time.Duration
	picker      PickerStrategy
	token       string
	clientName  string
	backups     []string
	tlsCfg      *tls.Config
	failoverDir string
}

// Option 定制 Client。
type Option func(*options)

// WithNamespace 设置缺省 namespace（各 API 未显式传参时使用）。
func WithNamespace(ns string) Option {
	return func(o *options) { o.namespace = ns }
}

// WithHeartbeatInterval 设置注册后的心跳周期。
func WithHeartbeatInterval(d time.Duration) Option {
	return func(o *options) { o.heartbeat = d }
}

// WithBackoff 设置 WS 重连退避区间。
func WithBackoff(min, max time.Duration) Option {
	return func(o *options) { o.backoffMin, o.backoffMax = min, max }
}

// WithPickerStrategy 设置 Subscribe 返回的 Picker 策略。
func WithPickerStrategy(s PickerStrategy) Option {
	return func(o *options) { o.picker = s }
}

// WithToken 设置鉴权 token：HTTP 请求加 Authorization: Bearer <token>，
// WS 拨号 URL 追加 ?token=<token>。
func WithToken(token string) Option {
	return func(o *options) { o.token = token }
}

// WithClientName 设置连接身份（通常传使用方自己的服务名）：WS 拨号 URL 追加
// ?client=<name>，服务端配置推送日志与订阅快照按它标识本连接；缺省不传，
// 服务端回退用连接对端地址 ip:port 标识。
func WithClientName(name string) Option {
	return func(o *options) { o.clientName = name }
}

// WithBackupServers 设置备份服务地址（自动过滤空串）；当前地址请求失败时轮换重试。
func WithBackupServers(addrs ...string) Option {
	return func(o *options) { o.backups = append(o.backups, addrs...) }
}

// WithTLSClient 启用 TLS：HTTP 基址切 https、WS 拨号切 wss，并携带该 tls.Config。
// 必须配置受信 CA（tls.Config{RootCAs: ...}）；服务端 --tls dev 的自签证书会写到
// {DataDir}/dev-cert.pem，可加载入 RootCAs 使用。
func WithTLSClient(cfg *tls.Config) Option {
	return func(o *options) { o.tlsCfg = cfg }
}

// Client mini-nacos 客户端门面；持有一条 WS 会话与一个 HTTP 客户端。
type Client struct {
	opts     options
	pick     *transport.Servers
	http     *http.Client
	tp       transport.Transport
	sess     *session.Session
	failover *fileCacheStore // 容灾快照存取；nil = 未开启（design-m8 §1）
	cancel   context.CancelFunc

	naming *Naming
	config *ConfigAPI

	changeLog *configChangeLog // 配置拉取/推送对比日志的最近已知值状态

	closeOnce sync.Once
}

// NewClient 连接 addr（如 "127.0.0.1:8848"）：建 WS transport + 会话并 Dial。
// Dial 失败时返回错误、不泄漏资源；开启 WithFailoverCache 时改为降级启动——
// 记录日志并返回可用快照兜底的客户端，transport 后台退避重连（design-m8 §1.2）。
func NewClient(addr string, opts ...Option) (*Client, error) {
	o := options{
		namespace:  DefaultNamespace,
		heartbeat:  DefaultHeartbeatInterval,
		backoffMin: DefaultBackoffMin,
		backoffMax: DefaultBackoffMax,
		picker:     PickerRoundRobin,
	}
	for _, opt := range opts {
		opt(&o)
	}

	pick := transport.NewServers(addr, o.backups...)
	cfg := transport.DefaultWSConfig(addr)
	cfg.BackoffMin, cfg.BackoffMax = o.backoffMin, o.backoffMax
	cfg.Servers = pick
	cfg.Token = o.token
	cfg.ClientName = o.clientName
	cfg.TLSClientConfig = o.tlsCfg

	changeLog := newConfigChangeLog()
	sessOpts := []session.Option{
		// 推送到达且 digest 变化时记录对比日志（与 ConfigAPI.Get 的拉取日志共用状态去重）
		session.WithConfigPushHook(func(ev ContentEvent) {
			changeLog.record("push", ev.Namespace, ev.Group, ev.DataID, ev.Content, ev.Digest)
		}),
	}
	var failover *fileCacheStore
	if o.failoverDir != "" { // 空串视为未开启
		failover = newFileCacheStore(o.failoverDir)
		sessOpts = append(sessOpts, session.WithCacheStore(failover))
		cfg.RetryForever = true
	}
	tp := transport.NewWS(cfg)

	httpClient := &http.Client{Timeout: 5 * time.Second}
	if o.tlsCfg != nil {
		httpClient.Transport = &http.Transport{TLSClientConfig: o.tlsCfg.Clone()}
	}

	ctx, cancel := context.WithCancel(context.Background())
	// 会话先于 Dial 构造，保证 OnReconnect 不会错过任何一次重连。
	sess := session.New(ctx, tp, sessOpts...)
	if err := tp.Dial(ctx); err != nil {
		if failover == nil {
			cancel()
			return nil, fmt.Errorf("mininacos: dial ws %s: %w", addr, err)
		}
		// 降级启动：订阅可先用快照最后已知值，首连由 retryLoop 后台退避重试，
		// 成功后 OnReconnect 重放订阅、digest 差异补推自动追平（design-m8 §1.2）。
		logf("dial ws %s failed, start degraded with failover cache: %v", addr, err)
	}

	c := &Client{
		opts:      o,
		pick:      pick,
		http:      httpClient,
		tp:        tp,
		sess:      sess,
		failover:  failover,
		cancel:    cancel,
		changeLog: changeLog,
	}
	c.naming = &Naming{c: c, beats: make(map[beatKey]*beatLoop)}
	c.config = &ConfigAPI{c: c}
	return c, nil
}

// Naming 返回服务发现 API。
func (c *Client) Naming() *Naming { return c.naming }

// Config 返回配置中心 API。
func (c *Client) Config() *ConfigAPI { return c.config }

// Close 尽力注销全部已注册实例（总上限 500ms）、停心跳并关闭传输；幂等。
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.naming.stopAllHeartbeats()

		dctx, dcancel := context.WithTimeout(context.Background(), closeDeadline)
		defer dcancel()
		c.naming.deregisterAll(dctx) // 尽力而为，注销失败不阻塞关闭

		c.cancel() // 停会话接收循环
		err = c.tp.Close()
		if c.failover != nil {
			c.failover.Close() // 落盘防抖窗口内未写的最后变更
		}
	})
	return err
}
