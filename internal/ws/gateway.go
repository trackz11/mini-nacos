// Package ws 实现 WebSocket 网关（design-m2 §6）：统一端点 /ws，
// 承载配置监听与服务实例订阅两类推送。每连接 read/write 双 pump + 有界 outbound；
// 慢消费者直接断开，由客户端重连 + digest 重放兜底。
package ws

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/zelinw/mini-nacos/internal/configsvc"
	"github.com/zelinw/mini-nacos/internal/metrics"
	"github.com/zelinw/mini-nacos/internal/naming"
)

const (
	writeWait   = 10 * time.Second
	pongWait    = 30 * time.Second // 无 pong 判死（§6.3）
	pingPeriod  = 25 * time.Second
	readLimit   = 64 << 10 // 客户端上行只有订阅帧
	outboundBuf = 256      // 满则断开该连接（慢消费者策略）
)

// Message 帧信封，与 sdk/transport.Message 同形（SDK 不 import internal，两侧各自定义）。
type Message struct {
	Type string          `json:"type"`
	Seq  uint64          `json:"seq"`
	Data json.RawMessage `json:"data"`
}

// 帧类型（design-m2 §6.1；指纹字段为 digest，v1.2 起 SHA-256）。
const (
	TypeConfigSubscribe    = "config.subscribe"
	TypeConfigUnsubscribe  = "config.unsubscribe"
	TypeConfigPush         = "config.push"
	TypeServiceSubscribe   = "service.subscribe"
	TypeServiceUnsubscribe = "service.unsubscribe"
	TypeServicePush        = "service.push"
	TypeSubscribeOK        = "subscribe.ok"
	TypeAck                = "ack"
	TypeError              = "error"
)

// 帧数据形状。

type configSubData struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	DataID    string `json:"dataId"`
	Digest    string `json:"digest"`
}

type serviceSubData struct {
	Namespace   string `json:"namespace"`
	ServiceName string `json:"serviceName"`
}

type configPushData struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	DataID    string `json:"dataId"`
	Digest    string `json:"digest"`
	Content   string `json:"content"`
}

type instanceDTO struct {
	IP           string            `json:"ip"`
	Port         int               `json:"port"`
	Weight       float64           `json:"weight"`
	Healthy      bool              `json:"healthy"`
	Metadata     map[string]string `json:"metadata"`
	RegisteredAt time.Time         `json:"registeredAt"`
}

type servicePushData struct {
	Namespace   string        `json:"namespace"`
	ServiceName string        `json:"serviceName"`
	Instances   []instanceDTO `json:"instances"`
}

type okData struct {
	Type string `json:"type"`
}

type errData struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Gateway WS 网关：订阅 configsvc/naming 的事件，按索引推送给订阅连接。
type Gateway struct {
	configs  *configsvc.Service
	naming   *naming.Service
	log      *slog.Logger
	upgrader websocket.Upgrader

	mu      sync.Mutex
	conns   map[string]*conn
	cfgSubs map[string]map[string]*conn // configsvc.Key.String() → connID → conn
	svcSubs map[string]map[string]*conn // "ns#svc" → connID → conn
	nextID  uint64
	closed  bool
}

// New 构造网关并订阅两个业务模块的事件；随后用 Handler() 挂到路由。
func New(configs *configsvc.Service, namingSvc *naming.Service, logger *slog.Logger) *Gateway {
	if logger == nil {
		logger = slog.Default()
	}
	g := &Gateway{
		configs: configs,
		naming:  namingSvc,
		log:     logger,
		upgrader: websocket.Upgrader{
			ReadBufferSize:  4096,
			WriteBufferSize: 4096,
			// M2 无鉴权（M3 加 token 校验），先放开 Origin
			CheckOrigin: func(*http.Request) bool { return true },
		},
		conns:   map[string]*conn{},
		cfgSubs: map[string]map[string]*conn{},
		svcSubs: map[string]map[string]*conn{},
	}
	configs.Subscribe(g.onConfigEvent)
	namingSvc.Subscribe(g.onServiceEvent)
	return g
}

// setConnGauge 以连接表长度刷新 ws 连接数 gauge（须持 g.mu 调用）。
func (g *Gateway) setConnGaugeLocked() {
	metrics.Default.Set("mini_nacos_ws_connections", float64(len(g.conns)), nil)
}

// Handler 返回 /ws 端点的 http.Handler。
func (g *Gateway) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			http.Error(w, "gateway closed", http.StatusServiceUnavailable)
			return
		}
		g.nextID++
		c := &conn{
			id:       fmt.Sprintf("c%d", g.nextID),
			g:        g,
			remoteIP: remoteIP(r),
			out:      make(chan Message, outboundBuf),
			done:     make(chan struct{}),
			cfgKeys:  map[string]struct{}{},
			svcKeys:  map[string]struct{}{},
		}
		g.conns[c.id] = c
		g.setConnGaugeLocked()
		g.mu.Unlock()

		wsConn, err := g.upgrader.Upgrade(w, r, nil)
		if err != nil {
			g.removeConn(c) // Upgrade 失败已自行写响应
			return
		}
		c.ws.Store(wsConn) // pumps 启动前完成；Gateway.Close 可与之并发，故用 atomic
		go c.writePump()
		go c.readPump()
	})
}

// Close 断开全部连接并清空索引；bootstrap 退出序第一位。幂等。
func (g *Gateway) Close() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	conns := make([]*conn, 0, len(g.conns))
	for _, c := range g.conns {
		conns = append(conns, c)
	}
	g.conns = map[string]*conn{}
	g.cfgSubs = map[string]map[string]*conn{}
	g.svcSubs = map[string]map[string]*conn{}
	g.mu.Unlock()
	for _, c := range conns {
		c.shutdown()
	}
}

// ---------- 帧处理 ----------

func (g *Gateway) handleFrame(c *conn, m Message) {
	switch m.Type {
	case TypeConfigSubscribe:
		var d configSubData
		if err := json.Unmarshal(m.Data, &d); err != nil {
			c.sendErr(m.Seq, 400, "bad config.subscribe data")
			return
		}
		if d.Namespace == "" {
			d.Namespace = "public"
		}
		if d.Group == "" {
			d.Group = "DEFAULT_GROUP"
		}
		key := configsvc.Key{Namespace: d.Namespace, Group: d.Group, DataID: d.DataID}
		g.subscribeConfig(c, key)
		// 先登记索引再比对快照（§6.2：重复无害、丢失不可）；
		// 比对/推送均按该连接应得版本（灰度白名单，design-m3 §7）
		cfg, err := g.configs.Get(key.Namespace, key.Group, key.DataID)
		switch {
		case err == nil:
			_, digest := configsvc.EffectiveFor(cfg, c.remoteIP)
			if d.Digest != "" && d.Digest == digest {
				c.send(okFrame(m.Seq, TypeConfigSubscribe))
			} else {
				c.send(configPushFrameFor(cfg, c.remoteIP))
			}
		default: // 配置尚不存在：登记等待未来发布
			c.send(okFrame(m.Seq, TypeConfigSubscribe))
		}
	case TypeConfigUnsubscribe:
		var d configSubData
		if err := json.Unmarshal(m.Data, &d); err != nil {
			c.sendErr(m.Seq, 400, "bad config.unsubscribe data")
			return
		}
		if d.Namespace == "" {
			d.Namespace = "public"
		}
		if d.Group == "" {
			d.Group = "DEFAULT_GROUP"
		}
		g.unsubscribeConfig(c, configsvc.Key{Namespace: d.Namespace, Group: d.Group, DataID: d.DataID})
		c.send(okFrame(m.Seq, TypeConfigUnsubscribe))
	case TypeServiceSubscribe:
		var d serviceSubData
		if err := json.Unmarshal(m.Data, &d); err != nil {
			c.sendErr(m.Seq, 400, "bad service.subscribe data")
			return
		}
		if d.Namespace == "" {
			d.Namespace = "public"
		}
		g.subscribeService(c, d.Namespace, d.ServiceName)
		// 快照立即推送；服务不存在推空列表（合法状态）
		instances := []instanceDTO{}
		if res, err := g.naming.ListInstances(d.Namespace, d.ServiceName, false); err == nil {
			instances = toDTOs(res.Instances)
		}
		c.send(servicePushFrame(d.Namespace, d.ServiceName, instances))
	case TypeServiceUnsubscribe:
		var d serviceSubData
		if err := json.Unmarshal(m.Data, &d); err != nil {
			c.sendErr(m.Seq, 400, "bad service.unsubscribe data")
			return
		}
		if d.Namespace == "" {
			d.Namespace = "public"
		}
		g.unsubscribeService(c, d.Namespace, d.ServiceName)
		c.send(okFrame(m.Seq, TypeServiceUnsubscribe))
	case TypeAck:
		// 对 push 的确认，本期仅统计不重试
	default:
		c.sendErr(m.Seq, 400, "unknown frame type "+m.Type)
	}
}

// ---------- 订阅索引（g.mu 保护；conn.cfgKeys/svcKeys 仅在持 g.mu 时访问） ----------

func (g *Gateway) subscribeConfig(c *conn, key configsvc.Key) {
	ks := key.String()
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.cfgSubs[ks] == nil {
		g.cfgSubs[ks] = map[string]*conn{}
	}
	g.cfgSubs[ks][c.id] = c
	c.cfgKeys[ks] = struct{}{}
}

func (g *Gateway) unsubscribeConfig(c *conn, key configsvc.Key) {
	g.mu.Lock()
	defer g.mu.Unlock()
	deleteSub(g.cfgSubs, key.String(), c)
	delete(c.cfgKeys, key.String())
}

func (g *Gateway) subscribeService(c *conn, ns, svc string) {
	ks := ns + "#" + svc
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.svcSubs[ks] == nil {
		g.svcSubs[ks] = map[string]*conn{}
	}
	g.svcSubs[ks][c.id] = c
	c.svcKeys[ks] = struct{}{}
}

func (g *Gateway) unsubscribeService(c *conn, ns, svc string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	deleteSub(g.svcSubs, ns+"#"+svc, c)
	delete(c.svcKeys, ns+"#"+svc)
}

func deleteSub(index map[string]map[string]*conn, ks string, c *conn) {
	if m := index[ks]; m != nil {
		delete(m, c.id)
		if len(m) == 0 {
			delete(index, ks)
		}
	}
}

// removeConn 连接断开时反查清理全部订阅与连接表。
func (g *Gateway) removeConn(c *conn) {
	c.shutdown()
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.conns, c.id)
	g.setConnGaugeLocked()
	for ks := range c.cfgKeys {
		deleteSub(g.cfgSubs, ks, c)
	}
	for ks := range c.svcKeys {
		deleteSub(g.svcSubs, ks, c)
	}
}

// ---------- 事件回调（发布在锁外、基于快照） ----------

func (g *Gateway) onConfigEvent(ev configsvc.ConfigChangedEvent) {
	ks := (configsvc.Key{Namespace: ev.Namespace, Group: ev.Group, DataID: ev.DataID}).String()
	g.mu.Lock()
	conns := make([]*conn, 0, len(g.cfgSubs[ks]))
	for _, c := range g.cfgSubs[ks] {
		conns = append(conns, c)
	}
	g.mu.Unlock()

	for _, c := range conns {
		if ev.Digest == "" { // 删除：推空内容，客户端据此感知配置已删
			c.send(configPushFrameFor(configsvc.Config{
				Namespace: ev.Namespace, Group: ev.Group, DataID: ev.DataID,
			}, c.remoteIP))
			continue
		}
		if cfg, err := g.configs.Get(ev.Namespace, ev.Group, ev.DataID); err == nil {
			// 灰度：白名单内连接推 beta、名单外推正式版（design-m3 §7）
			c.send(configPushFrameFor(cfg, c.remoteIP))
		}
	}
}

func (g *Gateway) onServiceEvent(ev naming.ChangeEvent) {
	ks := ev.Namespace + "#" + ev.ServiceName
	g.mu.Lock()
	conns := make([]*conn, 0, len(g.svcSubs[ks]))
	for _, c := range g.svcSubs[ks] {
		conns = append(conns, c)
	}
	g.mu.Unlock()
	if len(conns) == 0 {
		return
	}
	dtos := toDTOs(ev.Instances) // 事件携带已排序快照，只做一次转换
	for _, c := range conns {
		c.send(servicePushFrame(ev.Namespace, ev.ServiceName, dtos))
	}
}

// ---------- 连接 ----------

type conn struct {
	id        string
	g         *Gateway
	remoteIP  string                         // 灰度白名单判定（design-m3 §7）
	ws        atomic.Pointer[websocket.Conn] // Handler 升级成功后 Store；Close 可与之并发
	out       chan Message
	done      chan struct{}
	closeOnce sync.Once
	cfgKeys   map[string]struct{} // g.mu 保护
	svcKeys   map[string]struct{} // g.mu 保护
}

func (c *conn) readPump() {
	defer c.g.removeConn(c)
	ws := c.ws.Load()
	ws.SetReadLimit(readLimit)
	_ = ws.SetReadDeadline(time.Now().Add(pongWait))
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(pongWait))
	})
	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			return // shutdown 已由错误路径或对端触发；removeConn 幂等
		}
		var m Message
		if err := json.Unmarshal(data, &m); err != nil {
			c.sendErr(0, 400, "invalid frame: "+err.Error())
			continue
		}
		metrics.Default.Add("mini_nacos_ws_frames_total", 1, map[string]string{"dir": "in"})
		c.g.handleFrame(c, m)
	}
}

func (c *conn) writePump() {
	ws := c.ws.Load() // pump 启动前已 Store，此后不变
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			_ = ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				c.shutdown()
				return
			}
		case m := <-c.out:
			_ = ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := ws.WriteJSON(m); err != nil {
				c.shutdown()
				return
			}
			metrics.Default.Add("mini_nacos_ws_frames_total", 1, map[string]string{"dir": "out"})
		}
	}
}

// send 非阻塞投递；缓冲满（慢消费者）则断开该连接，客户端重连 + digest 重放兜底。
func (c *conn) send(m Message) {
	select {
	case <-c.done:
		return
	default:
	}
	select {
	case c.out <- m:
	default:
		c.g.log.Warn("slow consumer, dropping connection", slog.String("conn", c.id))
		metrics.Default.Add("mini_nacos_ws_slow_consumer_drops_total", 1, nil)
		c.shutdown()
	}
}

func (c *conn) sendErr(seq uint64, code int, msg string) {
	data, _ := json.Marshal(errData{Code: code, Message: msg})
	c.send(Message{Type: TypeError, Seq: seq, Data: data})
}

// shutdown 只关底层连接；两 pump 因读写错误退出，readPump 的 defer 负责索引清理。
func (c *conn) shutdown() {
	c.closeOnce.Do(func() {
		close(c.done)
		if w := c.ws.Load(); w != nil { // Upgrade 失败路径（removeConn 直调）尚未 Store
			_ = w.Close()
		}
	})
}

// ---------- 帧构造 ----------

func okFrame(seq uint64, echoType string) Message {
	data, _ := json.Marshal(okData{Type: echoType})
	return Message{Type: TypeSubscribeOK, Seq: seq, Data: data}
}

// configPushFrameFor 构造按连接来源 IP 应得版本的推送帧（灰度白名单判定）。
func configPushFrameFor(cfg configsvc.Config, remoteIP string) Message {
	content, digest := configsvc.EffectiveFor(cfg, remoteIP)
	data, _ := json.Marshal(configPushData{
		Namespace: cfg.Namespace, Group: cfg.Group, DataID: cfg.DataID,
		Digest: digest, Content: content,
	})
	return Message{Type: TypeConfigPush, Data: data}
}

// remoteIP 提取对端 IP（灰度白名单匹配用）。
func remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func servicePushFrame(ns, svc string, instances []instanceDTO) Message {
	data, _ := json.Marshal(servicePushData{Namespace: ns, ServiceName: svc, Instances: instances})
	return Message{Type: TypeServicePush, Data: data}
}

func toDTOs(insts []*naming.Instance) []instanceDTO {
	out := make([]instanceDTO, 0, len(insts))
	for _, in := range insts {
		out = append(out, instanceDTO{
			IP: in.IP, Port: in.Port, Weight: in.Weight,
			Healthy: in.Healthy, Metadata: in.Metadata, RegisteredAt: in.RegisteredAt,
		})
	}
	return out
}
