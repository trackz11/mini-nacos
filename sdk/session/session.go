// Package session 实现 SDK 会话层：订阅簿记、digest 幂等去重、回调分发与重连重放（§8.2）。
package session

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/zelinw/mini-nacos/sdk/transport"
)

// DefaultGroup 未显式指定 group 时的缺省值（与服务端一致）。
const DefaultGroup = "DEFAULT_GROUP"

// 帧类型常量（§6.1 帧协议表）。
const (
	frameConfigSubscribe    = "config.subscribe"
	frameConfigUnsubscribe  = "config.unsubscribe"
	frameConfigPush         = "config.push"
	frameServiceSubscribe   = "service.subscribe"
	frameServiceUnsubscribe = "service.unsubscribe"
	frameServicePush        = "service.push"
	frameAck                = "ack"
)

// ContentEvent 一次配置内容推送（config.push）。
type ContentEvent struct {
	Namespace string
	Group     string
	DataID    string
	Content   string
	Digest    string
}

// Instance 与服务端 REST /v1/ns/instance/list 的实例 DTO 完全同形（§6.1）。
type Instance struct {
	IP           string            `json:"ip"`
	Port         int               `json:"port"`
	Weight       float64           `json:"weight"`
	Healthy      bool              `json:"healthy"`
	Metadata     map[string]string `json:"metadata"`
	RegisteredAt time.Time         `json:"registeredAt"`
}

// dataKey 唯一确定一条配置订阅。
type dataKey struct {
	Namespace, Group, DataID string
}

// serviceKey 唯一确定一个服务订阅。
type serviceKey struct {
	Namespace, ServiceName string
}

type configSub struct {
	digest string // 本地已知内容指纹，push 到达时比对去重
	cb     func(ContentEvent)
}

type serviceSub struct {
	cb func([]Instance)
}

// Session 传输之上的会话层：维护订阅表，消费推送帧，分发回调，重连后重放订阅。
type Session struct {
	tp transport.Transport

	mu           sync.Mutex
	configSubs   map[dataKey]*configSub
	serviceSubs  map[serviceKey]*serviceSub
	serviceCache map[serviceKey][]Instance // 最近一次推送的实例快照（整体替换）
	seq          uint64

	ctx    context.Context
	cancel context.CancelFunc
}

// New 构造会话并启动接收循环；重连成功时自动重放全部订阅。
// 先接 OnReconnect 再 Dial 由调用方保证时序，避免错过首次重连。
func New(ctx context.Context, tp transport.Transport) *Session {
	ctx, cancel := context.WithCancel(ctx)
	s := &Session{
		tp:           tp,
		configSubs:   make(map[dataKey]*configSub),
		serviceSubs:  make(map[serviceKey]*serviceSub),
		serviceCache: make(map[serviceKey][]Instance),
		ctx:          ctx,
		cancel:       cancel,
	}
	tp.OnReconnect(s.replayAll)
	go s.run()
	return s
}

// run 消费入站帧直到 ctx 取消。
func (s *Session) run() {
	recv := s.tp.Recv()
	for {
		select {
		case <-s.ctx.Done():
			return
		case m, ok := <-recv:
			if !ok {
				return
			}
			s.dispatch(m)
		}
	}
}

// dispatch 按 type 分发；subscribe.ok/error/ack 本期仅统计不处理（§6.1）。
func (s *Session) dispatch(m transport.Message) {
	switch m.Type {
	case frameConfigPush:
		s.onConfigPush(m)
	case frameServicePush:
		s.onServicePush(m)
	}
}

// SubscribeConfig 登记配置订阅并发送 config.subscribe；localDigest 为本地已知指纹。
// 重复订阅同一 dataId：替换回调并重放订阅帧。
func (s *Session) SubscribeConfig(ns, group, dataID, localDigest string, cb func(ContentEvent)) error {
	if group == "" {
		group = DefaultGroup
	}
	key := dataKey{ns, group, dataID}
	s.mu.Lock()
	s.configSubs[key] = &configSub{digest: localDigest, cb: cb}
	seq := s.nextSeqLocked()
	s.mu.Unlock()
	return s.tp.Send(transport.Message{
		Type: frameConfigSubscribe,
		Seq:  seq,
		Data: mustJSON(configSubscribeData{
			Namespace: ns, Group: group, DataID: dataID, Digest: localDigest,
		}),
	})
}

// UnsubscribeConfig 退订配置。
func (s *Session) UnsubscribeConfig(ns, group, dataID string) error {
	if group == "" {
		group = DefaultGroup
	}
	key := dataKey{ns, group, dataID}
	s.mu.Lock()
	delete(s.configSubs, key)
	seq := s.nextSeqLocked()
	s.mu.Unlock()
	return s.tp.Send(transport.Message{
		Type: frameConfigUnsubscribe,
		Seq:  seq,
		Data: mustJSON(configSubscribeData{Namespace: ns, Group: group, DataID: dataID}),
	})
}

// SubscribeService 登记服务订阅并发送 service.subscribe；重复订阅替换回调并重放。
func (s *Session) SubscribeService(ns, serviceName string, cb func([]Instance)) error {
	key := serviceKey{ns, serviceName}
	s.mu.Lock()
	s.serviceSubs[key] = &serviceSub{cb: cb}
	seq := s.nextSeqLocked()
	s.mu.Unlock()
	return s.tp.Send(transport.Message{
		Type: frameServiceSubscribe,
		Seq:  seq,
		Data: mustJSON(serviceSubscribeData{Namespace: ns, ServiceName: serviceName}),
	})
}

// UnsubscribeService 退订服务。
func (s *Session) UnsubscribeService(ns, serviceName string) error {
	key := serviceKey{ns, serviceName}
	s.mu.Lock()
	delete(s.serviceSubs, key)
	delete(s.serviceCache, key)
	seq := s.nextSeqLocked()
	s.mu.Unlock()
	return s.tp.Send(transport.Message{
		Type: frameServiceUnsubscribe,
		Seq:  seq,
		Data: mustJSON(serviceSubscribeData{Namespace: ns, ServiceName: serviceName}),
	})
}

// replayAll 重连成功后重放全部订阅：config 带当前本地 digest，触发服务端差异推送。
func (s *Session) replayAll() {
	s.mu.Lock()
	configs := make([]dataKey, 0, len(s.configSubs))
	digests := make(map[dataKey]string, len(s.configSubs))
	for k, sub := range s.configSubs {
		configs = append(configs, k)
		digests[k] = sub.digest
	}
	services := make([]serviceKey, 0, len(s.serviceSubs))
	for k := range s.serviceSubs {
		services = append(services, k)
	}
	s.mu.Unlock()

	for _, k := range configs {
		s.mu.Lock()
		seq := s.nextSeqLocked()
		s.mu.Unlock()
		_ = s.tp.Send(transport.Message{
			Type: frameConfigSubscribe,
			Seq:  seq,
			Data: mustJSON(configSubscribeData{
				Namespace: k.Namespace, Group: k.Group, DataID: k.DataID, Digest: digests[k],
			}),
		})
	}
	for _, k := range services {
		s.mu.Lock()
		seq := s.nextSeqLocked()
		s.mu.Unlock()
		_ = s.tp.Send(transport.Message{
			Type: frameServiceSubscribe,
			Seq:  seq,
			Data: mustJSON(serviceSubscribeData{Namespace: k.Namespace, ServiceName: k.ServiceName}),
		})
	}
}

// onConfigPush 处理配置推送：digest 与本地相同则不触发回调（幂等去重），并对每条 push 回 ack。
func (s *Session) onConfigPush(m transport.Message) {
	var d configPushData
	if err := json.Unmarshal(m.Data, &d); err != nil {
		return
	}
	key := dataKey{d.Namespace, d.Group, d.DataID}

	var cb func(ContentEvent)
	var ev ContentEvent
	s.mu.Lock()
	if sub := s.configSubs[key]; sub != nil {
		if sub.digest != d.Digest {
			sub.digest = d.Digest
			cb = sub.cb
			ev = ContentEvent{
				Namespace: d.Namespace, Group: d.Group, DataID: d.DataID,
				Content: d.Content, Digest: d.Digest,
			}
		}
	}
	s.mu.Unlock()

	if cb != nil {
		cb(ev) // 回调在锁外执行
	}
	s.ack(m.Seq)
}

// onServicePush 处理服务推送：整体替换本地缓存后回调。
func (s *Session) onServicePush(m transport.Message) {
	var d servicePushData
	if err := json.Unmarshal(m.Data, &d); err != nil {
		return
	}
	key := serviceKey{d.Namespace, d.ServiceName}
	insts := d.Instances
	if insts == nil {
		insts = []Instance{}
	}

	var cb func([]Instance)
	s.mu.Lock()
	if sub := s.serviceSubs[key]; sub != nil {
		s.serviceCache[key] = insts
		cb = sub.cb
	}
	s.mu.Unlock()

	if cb != nil {
		cb(insts)
	}
}

// ack 对 push 回确认帧：data 为 {"seq":<push 的 seq>}（本期仅统计，不重试）。
func (s *Session) ack(seq uint64) {
	_ = s.tp.Send(transport.Message{
		Type: frameAck,
		Seq:  seq,
		Data: mustJSON(ackData{Seq: seq}),
	})
}

// nextSeqLocked 分配帧序号；调用方须持有 s.mu。
func (s *Session) nextSeqLocked() uint64 {
	s.seq++
	return s.seq
}

// 帧负载形状（§6.1 data 形状列）。

type configSubscribeData struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	DataID    string `json:"dataId"`
	Digest    string `json:"digest,omitempty"`
}

type serviceSubscribeData struct {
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

type servicePushData struct {
	Namespace   string     `json:"namespace"`
	ServiceName string     `json:"serviceName"`
	Instances   []Instance `json:"instances"`
}

type ackData struct {
	Seq uint64 `json:"seq"`
}

// mustJSON 序列化帧负载；负载均为纯数据结构，序列化失败（不应发生）回退 null。
func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("null")
	}
	return b
}
