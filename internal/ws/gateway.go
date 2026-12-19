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
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/trackz11/mini-nacos/internal/configsvc"
	"github.com/trackz11/mini-nacos/internal/metrics"
	"github.com/trackz11/mini-nacos/internal/naming"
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
			id:         fmt.Sprintf("c%d", g.nextID),
			g:          g,
			client:     r.URL.Query().Get("client"), // SDK 上报的服务名，未上报为空串
			remoteIP:   remoteIP(r),
			remoteAddr: r.RemoteAddr,
			out:        make(chan Message, outboundBuf),
			done:       make(chan struct{}),
			cfgKeys:    map[string]struct{}{},
			svcKeys:    map[string]struct{}{},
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
				g.pushConfigTo(c, cfg, "subscribe")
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

// pushConfigTo 按该连接应得版本（灰度白名单）推送配置并记录日志：谁收到了什么配置。
// reason 标记推送来源："subscribe"（订阅应答补推）/"change"（发布变更）/"delete"（配置删除）。
// EffectiveFor 对零值 Config 返回空内容+空 digest，删除推送依赖此行为。
func (g *Gateway) pushConfigTo(c *conn, cfg configsvc.Config, reason string) {
	content, digest := configsvc.EffectiveFor(cfg, c.remoteIP)
	c.send(configPushFrame(cfg.Namespace, cfg.Group, cfg.DataID, content, digest))
	g.log.Info("config push",
		slog.String("client", c.identity()),
		slog.String("namespace", cfg.Namespace),
		slog.String("group", cfg.Group),
		slog.String("dataId", cfg.DataID),
		slog.String("digest", digest),
		slog.String("reason", reason))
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

// SubscriptionsSnapshot 订阅关系快照（design-m5 §2.1，/v1/operator/subscriptions 数据源）：
// 两级索引浅拷贝为值切片，调用方无需加锁；clients 按 id 排序保证输出稳定。
func (g *Gateway) SubscriptionsSnapshot() any {
	g.mu.Lock()
	defer g.mu.Unlock()
	cfgs := make([]map[string]any, 0, len(g.cfgSubs))
	for ks, conns := range g.cfgSubs {
		ns, group, dataID := splitConfigKey(ks)
		cfgs = append(cfgs, map[string]any{
			"namespace": ns, "group": group, "dataId": dataID,
			"clients": clientViews(conns),
		})
	}
	svcs := make([]map[string]any, 0, len(g.svcSubs))
	for ks, conns := range g.svcSubs {
		ns, svc := splitServiceKey(ks)
		svcs = append(svcs, map[string]any{
			"namespace": ns, "serviceName": svc,
			"clients": clientViews(conns),
		})
	}
	sortMapsByString(cfgs, "namespace", "group", "dataId")
	sortMapsByString(svcs, "namespace", "serviceName")
	return map[string]any{
		"configCount": len(cfgs), "serviceCount": len(svcs),
		"configs": cfgs, "services": svcs,
	}
}

// clientViews 连接表 → 稳定排序的 [{id, client, remoteIP}] 视图。
func clientViews(conns map[string]*conn) []map[string]any {
	out := make([]map[string]any, 0, len(conns))
	for _, c := range conns {
		out = append(out, map[string]any{"id": c.id, "client": c.identity(), "remoteIP": c.remoteIP})
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i]["id"].(string) < out[j]["id"].(string)
	})
	return out
}

func splitConfigKey(ks string) (ns, group, dataID string) {
	parts := strings.SplitN(ks, "#", 3)
	if len(parts) == 3 {
		return parts[0], parts[1], parts[2]
	}
	return ks, "", ""
}

func splitServiceKey(ks string) (ns, svc string) {
	if i := strings.Index(ks, "#"); i >= 0 {
		return ks[:i], ks[i+1:]
	}
	return ks, ""
}

// sortMapsByString 按 keys 依次比较 map 的字符串字段，稳定输出。
func sortMapsByString(ms []map[string]any, keys ...string) {
	sort.Slice(ms, func(i, j int) bool {
		for _, k := range keys {
			a, _ := ms[i][k].(string)
			b, _ := ms[j][k].(string)
			if a != b {
				return a < b
			}
		}
		return false
	})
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
			g.pushConfigTo(c, configsvc.Config{
				Namespace: ev.Namespace, Group: ev.Group, DataID: ev.DataID,
			}, "delete")
			continue
		}
		if cfg, err := g.configs.Get(ev.Namespace, ev.Group, ev.DataID); err == nil {
			// 灰度：白名单内连接推 beta、名单外推正式版（design-m3 §7）
			g.pushConfigTo(c, cfg, "change")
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
	id         string
	g          *Gateway
	client     string                         // SDK 拨号 URL ?client= 上报的服务名；空串 = 未上报
	remoteIP   string                         // 灰度白名单判定（design-m3 §7）
	remoteAddr string                         // 完整对端地址 ip:port，未上报 client 时作为展示身份
	ws         atomic.Pointer[websocket.Conn] // Handler 升级成功后 Store；Close 可与之并发
	out        chan Message
	done       chan struct{}
	closeOnce  sync.Once
	cfgKeys    map[string]struct{} // g.mu 保护
	svcKeys    map[string]struct{} // g.mu 保护
}

// identity 连接的展示身份：SDK 上报的服务名优先，未上报回退对端地址 ip:port。
func (c *conn) identity() string {
	if c.client != "" {
		return c.client
	}
	return c.remoteAddr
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
		c.g.log.Warn("slow consumer, dropping connection",
			slog.String("conn", c.id), slog.String("client", c.identity()))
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

// configPushFrame 构造配置推送帧；content/digest 已由调用方按灰度白名单选定。
func configPushFrame(ns, group, dataID, content, digest string) Message {
	data, _ := json.Marshal(configPushData{
		Namespace: ns, Group: group, DataID: dataID,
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
