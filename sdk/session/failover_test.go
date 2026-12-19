package session

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/sdk/transport"
)

// stubTransport 不建真连接的传输桩：记录发出的帧，可手工注入入站帧（design-m8 §1.4）。
type stubTransport struct {
	recv chan transport.Message

	mu   sync.Mutex
	sent []transport.Message
	acks int
}

func newStubTransport() *stubTransport {
	return &stubTransport{recv: make(chan transport.Message, 64)}
}

func (f *stubTransport) Dial(context.Context) error { return nil }

func (f *stubTransport) Send(m transport.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if m.Type == frameAck {
		f.acks++
	}
	f.sent = append(f.sent, m)
	return nil
}

func (f *stubTransport) Recv() <-chan transport.Message { return f.recv }
func (f *stubTransport) OnReconnect(func())             {}
func (f *stubTransport) Close() error                   { return nil }

// push 注入一条入站帧（模拟服务端推送）。
func (f *stubTransport) push(m transport.Message) { f.recv <- m }

// sentFrames 返回已发出的指定类型帧。
func (f *stubTransport) sentFrames(typ string) []transport.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []transport.Message
	for _, m := range f.sent {
		if m.Type == typ {
			out = append(out, m)
		}
	}
	return out
}

func (f *stubTransport) ackCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.acks
}

// memStore 内存版 CacheStore：可预置快照供播种，记录 Save 次数与最新快照。
type memStore struct {
	mu     sync.Mutex
	loaded bool
	snap   Snapshot
	saves  int
}

func (m *memStore) Load() (Snapshot, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snap, m.loaded
}

func (m *memStore) Save(snap Snapshot) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snap = snap
	m.loaded = true
	m.saves++
}

func (m *memStore) saveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.saves
}

func (m *memStore) snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snap
}

// servicePush 构造一条服务推送帧（configPush 见 session_test.go）。
func servicePush(serviceName string, insts []Instance) transport.Message {
	return transport.Message{
		Type: frameServicePush,
		Seq:  0, // 服务端主动推送 seq 置 0（§6.1）
		Data: mustJSON(servicePushData{Namespace: "public", ServiceName: serviceName, Instances: insts}),
	}
}

// TestSession_SeedConfigFromCache 预置快照 → New + SubscribeConfig 立即收到
// FromCache=true 的回调；订阅帧携带快照 digest，服务端值相同则无重复回调。
func TestSession_SeedConfigFromCache(t *testing.T) {
	store := &memStore{loaded: true, snap: Snapshot{
		Configs: []CachedConfig{{
			Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml",
			Digest: "seeddigest", Content: "seed-content",
		}},
	}}
	tp := newStubTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := New(ctx, tp, WithCacheStore(store))

	events := make(chan ContentEvent, 8)
	require.NoError(t, s.SubscribeConfig("public", "DEFAULT_GROUP", "app.yaml", "", func(e ContentEvent) {
		events <- e
	}))

	// 播种命中：订阅即刻（未等任何推送）拿到快照最后已知值
	select {
	case e := <-events:
		require.True(t, e.FromCache)
		require.Equal(t, "seed-content", e.Content)
		require.Equal(t, "seeddigest", e.Digest)
	case <-time.After(3 * time.Second):
		t.Fatal("no seeded config event")
	}

	// 订阅帧仍照常发送，且携带快照 digest（服务端据此做差异补推）
	var subDigest string
	eventually(t, func() bool {
		for _, m := range tp.sentFrames(frameConfigSubscribe) {
			var d configSubscribeData
			if json.Unmarshal(m.Data, &d) == nil && d.DataID == "app.yaml" {
				subDigest = d.Digest
			}
		}
		return subDigest != ""
	})
	require.Equal(t, "seeddigest", subDigest)

	// 服务端推相同 digest：不重复回调（digest 差异补推机制复用）
	tp.push(configPush("DEFAULT_GROUP", "app.yaml", "seeddigest", "seed-content"))
	eventually(t, func() bool { return tp.ackCount() >= 1 }) // 该 push 已处理完（ack 在回调判定之后）
	require.Empty(t, events, "digest 相同的 push 不应再次触发回调")

	// digest 变化：正常在线回调（FromCache=false）
	tp.push(configPush("DEFAULT_GROUP", "app.yaml", "newdigest", "v2"))
	eventually(t, func() bool { return len(events) == 1 })
	e := <-events
	require.False(t, e.FromCache)
	require.Equal(t, "v2", e.Content)
}

// TestSession_SeedServiceFromCache 预置服务快照 → SubscribeService 立即以最后
// 已知实例列表（含健康位）触发回调；在线推送整体替换后再次回调。
func TestSession_SeedServiceFromCache(t *testing.T) {
	store := &memStore{loaded: true, snap: Snapshot{
		Services: []CachedService{{
			Namespace: "public", ServiceName: "order-svc",
			Instances: []Instance{
				{IP: "10.0.0.1", Port: 8001, Weight: 1, Healthy: true},
				{IP: "10.0.0.2", Port: 8002, Weight: 2, Healthy: false},
			},
		}},
	}}
	tp := newStubTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := New(ctx, tp, WithCacheStore(store))

	calls := make(chan []Instance, 8)
	require.NoError(t, s.SubscribeService("public", "order-svc", func(insts []Instance) {
		calls <- insts
	}))

	select {
	case insts := <-calls:
		require.Len(t, insts, 2)
		require.Equal(t, "10.0.0.1", insts[0].IP)
		require.False(t, insts[1].Healthy)
	case <-time.After(3 * time.Second):
		t.Fatal("no seeded service event")
	}
	eventually(t, func() bool { return len(tp.sentFrames(frameServiceSubscribe)) == 1 }) // 订阅帧照常发送

	// 在线推送：整体替换并再次回调
	tp.push(servicePush("order-svc", []Instance{{IP: "10.0.0.9", Port: 8009, Weight: 1, Healthy: true}}))
	eventually(t, func() bool { return len(calls) == 1 })
	insts := <-calls
	require.Len(t, insts, 1)
	require.Equal(t, "10.0.0.9", insts[0].IP)
}

// TestSession_PersistPushToCacheStore 推送 config.push/service.push 后 CacheStore
// 的 Save 被调用且内容正确。
func TestSession_PersistPushToCacheStore(t *testing.T) {
	store := &memStore{} // 空快照：无播种
	tp := newStubTransport()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := New(ctx, tp, WithCacheStore(store))

	require.NoError(t, s.SubscribeConfig("public", "DEFAULT_GROUP", "app.yaml", "", func(ContentEvent) {}))
	require.NoError(t, s.SubscribeService("public", "order-svc", func([]Instance) {}))

	tp.push(configPush("DEFAULT_GROUP", "app.yaml", "d1", "v1"))
	tp.push(servicePush("order-svc", []Instance{{IP: "10.0.0.1", Port: 8001, Weight: 1, Healthy: true}}))

	eventually(t, func() bool { return store.saveCount() >= 2 })
	snap := store.snapshot()
	require.False(t, snap.SavedAt.IsZero())
	require.Len(t, snap.Configs, 1)
	require.Equal(t, "public", snap.Configs[0].Namespace)
	require.Equal(t, "DEFAULT_GROUP", snap.Configs[0].Group)
	require.Equal(t, "app.yaml", snap.Configs[0].DataID)
	require.Equal(t, "d1", snap.Configs[0].Digest)
	require.Equal(t, "v1", snap.Configs[0].Content)
	require.Len(t, snap.Services, 1)
	require.Equal(t, "order-svc", snap.Services[0].ServiceName)
	require.Len(t, snap.Services[0].Instances, 1)
	require.Equal(t, "10.0.0.1", snap.Services[0].Instances[0].IP)
	require.True(t, snap.Services[0].Instances[0].Healthy)

	// 退订后推送不再写该条目：UnsubscribeConfig 同步移除内容缓存
	require.NoError(t, s.UnsubscribeConfig("public", "DEFAULT_GROUP", "app.yaml"))
	tp.push(configPush("DEFAULT_GROUP", "app.yaml", "d2", "v2"))
	eventually(t, func() bool { return store.saveCount() >= 3 })
	snap = store.snapshot()
	require.Empty(t, snap.Configs, "退订后配置不应再进快照")
}
