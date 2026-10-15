package transport

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"math/rand"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// recvBuffer 入站通道缓冲；慢消费者阻塞读循环，靠服务端断开 + 重连重放兜底。
const recvBuffer = 256

const (
	writeWait   = 5 * time.Second // 单次数据帧/控制帧写超时
	dialTimeout = 5 * time.Second // 握手超时
	idlePeriods = 3               // 读空闲超时 = 3 × PingPeriod
)

// WSConfig wsTransport 参数。
type WSConfig struct {
	Addr string // 服务地址 host:port，连接 ws://<Addr>/ws；Servers 非 nil 时忽略
	// Servers 多服务端地址；nil = 单地址模式（只用 Addr）
	Servers *Servers
	// Token 鉴权 token；非空时拨号 URL 追加 ?token=<url-encoded>
	Token string
	// ClientName 连接身份（通常为使用方服务名）；非空时拨号 URL 追加
	// ?client=<url-encoded>，服务端推送日志与订阅快照按它展示，缺省用对端地址。
	ClientName      string
	BackoffMin      time.Duration // 重连退避下限
	BackoffMax      time.Duration // 重连退避上限
	PingPeriod      time.Duration // ping 周期；同时决定读空闲超时（3 倍）
	Jitter          float64       // 退避抖动幅度（0.2 = ±20%）
	TLSClientConfig *tls.Config   // 非空 = wss + 该 TLS 配置（M7）
	// RetryForever 首连全部地址失败后不放弃，转后台按退避持续重试（容灾降级启动，
	// design-m8 §1.2）；Dial 仍返回最后一次错误，成功后触发 OnReconnect。
	// 缺省 false = 首连失败即放弃（现状）。
	RetryForever bool
}

// DefaultWSConfig 返回 §8.1 默认参数：1s 起、×2、上限 30s、±20% 抖动、20s ping。
func DefaultWSConfig(addr string) WSConfig {
	return WSConfig{
		Addr:       addr,
		BackoffMin: time.Second,
		BackoffMax: 30 * time.Second,
		PingPeriod: 20 * time.Second,
		Jitter:     0.2,
	}
}

// wsTransport Transport 的 WebSocket 实现。
// 重连在 Transport 内部完成；重连成功后调用全部 OnReconnect 回调。
type wsTransport struct {
	cfg WSConfig

	recv chan Message // 跨重连持久的入站通道

	mu       sync.Mutex
	conn     *websocket.Conn
	connDead chan struct{} // 当前连接断开时关闭
	closed   bool

	writeMu sync.Mutex // 数据帧串行写（WriteControl 并发安全，不走此锁）

	cbMu    sync.Mutex
	onRecon []func()

	done      chan struct{}
	closeOnce sync.Once
}

// NewWS 构造 WebSocket Transport；Dial 成功前 Recv 为空、Send 报错。
func NewWS(cfg WSConfig) Transport {
	return &wsTransport{
		cfg:  cfg,
		recv: make(chan Message, recvBuffer),
		done: make(chan struct{}),
	}
}

// dialURL 构造拨号地址：ws://<addr>/ws；多地址模式取 Servers 当前地址，
// Token / ClientName 非空时追加对应查询参数。
func (t *wsTransport) dialURL() string {
	addr := t.cfg.Addr
	if t.cfg.Servers != nil {
		addr = t.cfg.Servers.Current()
	}
	scheme := "ws"
	if t.cfg.TLSClientConfig != nil {
		scheme = "wss"
	}
	u := url.URL{Scheme: scheme, Host: addr, Path: "/ws"}
	q := url.Values{}
	if t.cfg.Token != "" {
		q.Set("token", t.cfg.Token)
	}
	if t.cfg.ClientName != "" {
		q.Set("client", t.cfg.ClientName)
	}
	if len(q) > 0 {
		u.RawQuery = q.Encode()
	}
	return u.String()
}

// Dial 建立首条连接；失败立即返回错误，之后的断线由内部退避重连接管。
// 多地址模式依次尝试全部地址（每次失败换下一个），全部失败返回最后一次错误。
func (t *wsTransport) Dial(ctx context.Context) error {
	t.mu.Lock()
	switch {
	case t.closed:
		t.mu.Unlock()
		return ErrClosed
	case t.conn != nil:
		t.mu.Unlock()
		return errors.New("transport already dialed")
	}
	t.mu.Unlock()

	attempts := 1
	if t.cfg.Servers != nil {
		attempts = t.cfg.Servers.Len()
	}
	var conn *websocket.Conn
	var err error
	for i := 0; i < attempts; i++ {
		conn, err = t.dialOnce(ctx)
		if err == nil {
			break
		}
		if t.cfg.Servers != nil {
			t.cfg.Servers.Rotate() // 本次失败，下次尝试切到下一个地址
		}
	}
	if err != nil {
		if t.cfg.RetryForever && !t.isClosed() {
			go t.retryLoop() // 容灾降级启动：首连失败转后台退避重试（design-m8 §1.2）
		}
		return err
	}
	dead := t.swapConn(conn)
	go t.readLoop(conn, dead)
	go t.pingLoop(conn, dead)
	go t.supervise(dead)
	return nil
}

// retryLoop 首连失败的兜底：按退避（含抖动）反复尝试，多地址模式轮换地址；
// 成功后接管常规连接管理并触发重连回调（会话层据此重放订阅）。
func (t *wsTransport) retryLoop() {
	backoff := t.cfg.BackoffMin
	for {
		if !t.sleep(t.jitter(backoff)) {
			return // Close 期间退出
		}
		conn, err := t.dialOnce(context.Background())
		if err != nil {
			if t.cfg.Servers != nil && t.cfg.Servers.Len() > 1 {
				t.cfg.Servers.Rotate() // 换一个地址再退避重试
			}
			backoff = t.nextBackoff(backoff)
			continue
		}
		if t.isClosed() {
			_ = conn.Close()
			return
		}
		dead := t.swapConn(conn)
		go t.readLoop(conn, dead)
		go t.pingLoop(conn, dead)
		go t.supervise(dead)
		t.fireReconnect()
		return
	}
}

// supervise 连接断开后按指数退避（含抖动）重连，成功后重置退避并触发回调。
func (t *wsTransport) supervise(dead chan struct{}) {
	backoff := t.cfg.BackoffMin
	for {
		select {
		case <-t.done:
			return
		case <-dead:
		}
		if t.isClosed() {
			return
		}
		for {
			if !t.sleep(t.jitter(backoff)) {
				return
			}
			conn, err := t.dialOnce(context.Background())
			if err != nil {
				// 多地址：换一个地址再退避重试；连接成功则粘住当前地址不轮换。
				if t.cfg.Servers != nil && t.cfg.Servers.Len() > 1 {
					t.cfg.Servers.Rotate()
				}
				backoff = t.nextBackoff(backoff)
				continue
			}
			backoff = t.cfg.BackoffMin // 成功后重置退避
			dead = t.swapConn(conn)
			go t.readLoop(conn, dead)
			go t.pingLoop(conn, dead)
			t.fireReconnect()
			break
		}
	}
}

// dialOnce 单次拨号；TLSClientConfig 非空时走 wss。
func (t *wsTransport) dialOnce(ctx context.Context) (*websocket.Conn, error) {
	d := &websocket.Dialer{HandshakeTimeout: dialTimeout}
	if t.cfg.TLSClientConfig != nil {
		d.TLSClientConfig = t.cfg.TLSClientConfig
	}
	conn, _, err := d.DialContext(ctx, t.dialURL(), nil)
	if err != nil {
		return nil, err
	}
	return conn, nil
}

// swapConn 原子替换当前连接，返回新连接的断开信号。
func (t *wsTransport) swapConn(conn *websocket.Conn) chan struct{} {
	t.mu.Lock()
	old := t.conn
	dead := make(chan struct{})
	t.conn = conn
	t.connDead = dead
	t.mu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return dead
}

// readLoop 解析入站帧进 recv 通道；退出时关闭 dead 通知 supervise。
func (t *wsTransport) readLoop(conn *websocket.Conn, dead chan struct{}) {
	defer close(dead)
	idleTimeout := t.cfg.PingPeriod * idlePeriods
	if idleTimeout <= 0 {
		idleTimeout = 60 * time.Second
	}
	// 收到服务端 ping：回 pong 并刷新读空闲 deadline（默认 ping 处理器不刷 deadline）。
	conn.SetPingHandler(func(appData string) error {
		now := time.Now()
		_ = conn.SetReadDeadline(now.Add(idleTimeout))
		err := conn.WriteControl(websocket.PongMessage, []byte(appData), now.Add(writeWait))
		if err == websocket.ErrCloseSent {
			return nil
		}
		return err
	})
	for {
		_ = conn.SetReadDeadline(time.Now().Add(idleTimeout))
		_, payload, err := conn.ReadMessage()
		if err != nil {
			return
		}
		var m Message
		if err := json.Unmarshal(payload, &m); err != nil {
			continue // 坏帧丢弃，连接保持
		}
		select {
		case t.recv <- m:
		case <-t.done:
			return
		}
	}
}

// pingLoop 周期发送 ping；WriteControl 与数据帧写并发安全。
func (t *wsTransport) pingLoop(conn *websocket.Conn, dead chan struct{}) {
	if t.cfg.PingPeriod <= 0 {
		return
	}
	ticker := time.NewTicker(t.cfg.PingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-dead:
			return
		case <-t.done:
			return
		case <-ticker.C:
			if err := conn.WriteControl(websocket.PingMessage, nil, time.Now().Add(writeWait)); err != nil {
				return
			}
		}
	}
}

// Send 串行写一帧；未连接或已关闭返回错误，由会话层重放兜底。
func (t *wsTransport) Send(m Message) error {
	t.mu.Lock()
	conn, closed := t.conn, t.closed
	t.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if conn == nil {
		return errors.New("transport not connected")
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	t.writeMu.Lock()
	defer t.writeMu.Unlock()
	_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
	return conn.WriteMessage(websocket.TextMessage, data)
}

// Recv 返回入站通道；通道跨重连持久。
func (t *wsTransport) Recv() <-chan Message { return t.recv }

// OnReconnect 注册重连成功回调；回调 panic 不传导。
func (t *wsTransport) OnReconnect(fn func()) {
	t.cbMu.Lock()
	defer t.cbMu.Unlock()
	t.onRecon = append(t.onRecon, fn)
}

// fireReconnect 依次执行全部重连回调，单个回调 panic 被吞掉。
func (t *wsTransport) fireReconnect() {
	t.cbMu.Lock()
	fns := make([]func(), len(t.onRecon))
	copy(fns, t.onRecon)
	t.cbMu.Unlock()
	for _, fn := range fns {
		func() {
			defer func() { _ = recover() }()
			fn()
		}()
	}
}

// Close 幂等关闭：停重连、关当前连接；此后 Send 返回 ErrClosed。
func (t *wsTransport) Close() error {
	var err error
	t.closeOnce.Do(func() {
		t.mu.Lock()
		t.closed = true
		conn := t.conn
		t.mu.Unlock()
		close(t.done)
		if conn != nil {
			_ = conn.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(writeWait))
			err = conn.Close()
		}
	})
	return err
}

func (t *wsTransport) isClosed() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.closed
}

// sleep 等待 d；期间 Close 立即返回 false。
func (t *wsTransport) sleep(d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-t.done:
		return false
	case <-timer.C:
		return true
	}
}

// jitter 给退避加 ±Jitter 抖动，防止重连惊群。
func (t *wsTransport) jitter(d time.Duration) time.Duration {
	j := t.cfg.Jitter
	if j <= 0 {
		return d
	}
	if j > 1 {
		j = 1
	}
	factor := 1 - j + 2*j*rand.Float64()
	return time.Duration(float64(d) * factor)
}

// nextBackoff 指数退避 ×2，封顶 BackoffMax。
func (t *wsTransport) nextBackoff(cur time.Duration) time.Duration {
	next := cur * 2
	if next > t.cfg.BackoffMax {
		return t.cfg.BackoffMax
	}
	return next
}
