package session

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/sdk/transport"
)

// fakeGateway 最小 WS 网关：记录连接、订阅帧与 ack 数，可按需向最后一条连接推帧。
type fakeGateway struct {
	mu    sync.Mutex
	conns []*websocket.Conn
	subs  []transport.Message
	acks  int
}

func (f *fakeGateway) start(t *testing.T) *httptest.Server {
	t.Helper()
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		f.mu.Lock()
		f.conns = append(f.conns, c)
		f.mu.Unlock()
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			var m transport.Message
			if json.Unmarshal(data, &m) != nil {
				continue
			}
			f.mu.Lock()
			if m.Type == frameAck {
				f.acks++
			} else {
				f.subs = append(f.subs, m)
			}
			f.mu.Unlock()
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// push 向最后一条连接写一帧。
func (f *fakeGateway) push(t *testing.T, m transport.Message) {
	t.Helper()
	f.mu.Lock()
	conns := f.conns
	f.mu.Unlock()
	require.NotEmpty(t, conns)
	data, err := json.Marshal(m)
	require.NoError(t, err)
	require.NoError(t, conns[len(conns)-1].WriteMessage(websocket.TextMessage, data))
}

func (f *fakeGateway) subCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.subs)
}

func (f *fakeGateway) ackCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.acks
}

// eventually 每 10ms 轮询 cond，3s 超时即 Fatal。
func eventually(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met within 3s")
}

func configPush(group, dataID, digest, content string) transport.Message {
	return transport.Message{
		Type: frameConfigPush,
		Seq:  0, // 服务端主动推送 seq 置 0（§6.1）
		Data: mustJSON(configPushData{
			Namespace: "public", Group: group, DataID: dataID,
			Digest: digest, Content: content,
		}),
	}
}

func TestSession_DigestDedup(t *testing.T) {
	gw := &fakeGateway{}
	addr := strings.TrimPrefix(gw.start(t).URL, "http://")

	cfg := transport.DefaultWSConfig(addr)
	cfg.PingPeriod = time.Minute // 测试内不做保活
	tp := transport.NewWS(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, tp.Dial(ctx))
	s := New(ctx, tp)

	var calls atomic.Int32
	var lastDigest atomic.Value
	require.NoError(t, s.SubscribeConfig("public", "DEFAULT_GROUP", "app.yaml", "", func(e ContentEvent) {
		calls.Add(1)
		lastDigest.Store(e.Digest)
	}))

	eventually(t, func() bool { return gw.subCount() >= 1 }) // 服务端已登记订阅

	// 两条相同 digest 的 push：回调只触发一次，但每条都有 ack
	gw.push(t, configPush("DEFAULT_GROUP", "app.yaml", "aaa111", "v1"))
	gw.push(t, configPush("DEFAULT_GROUP", "app.yaml", "aaa111", "v1"))
	eventually(t, func() bool { return gw.ackCount() >= 2 })
	require.Equal(t, int32(1), calls.Load(), "相同 digest 的重复 push 只触发一次回调")
	require.Equal(t, "aaa111", lastDigest.Load())

	// digest 变化：再次触发
	gw.push(t, configPush("DEFAULT_GROUP", "app.yaml", "bbb222", "v2"))
	eventually(t, func() bool { return calls.Load() == 2 })
	require.Equal(t, "bbb222", lastDigest.Load())

	require.NoError(t, s.UnsubscribeConfig("public", "", "app.yaml")) // 空 group 归一化
}

// TestSession_LatestConfigAndSeed 本地内容缓存生命周期：未订阅不命中 →
// 推送维护最新值 → SeedConfig 播种（不覆盖推送已更新的值）→ 退订即失效。
func TestSession_LatestConfigAndSeed(t *testing.T) {
	gw := &fakeGateway{}
	addr := strings.TrimPrefix(gw.start(t).URL, "http://")

	cfg := transport.DefaultWSConfig(addr)
	cfg.PingPeriod = time.Minute
	tp := transport.NewWS(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, tp.Dial(ctx))
	s := New(ctx, tp)

	// 未订阅：不命中
	_, _, ok := s.LatestConfig("public", "DEFAULT_GROUP", "app.yaml")
	require.False(t, ok)

	// 订阅后无已知内容：仍不命中（调用方应走 HTTP）
	require.NoError(t, s.SubscribeConfig("public", "DEFAULT_GROUP", "app.yaml", "", func(e ContentEvent) {}))
	_, _, ok = s.LatestConfig("public", "DEFAULT_GROUP", "app.yaml")
	require.False(t, ok)

	// SeedConfig 在监听中且无已知内容时播种（模拟一次 HTTP 拉取结果）
	s.SeedConfig("public", "DEFAULT_GROUP", "app.yaml", "v1", "aaa111")
	content, digest, ok := s.LatestConfig("public", "DEFAULT_GROUP", "app.yaml")
	require.True(t, ok)
	require.Equal(t, "v1", content)
	require.Equal(t, "aaa111", digest)

	// 推送到达：缓存随 digest 变化整体替换
	gw.push(t, configPush("DEFAULT_GROUP", "app.yaml", "bbb222", "v2"))
	eventually(t, func() bool {
		c, _, ok := s.LatestConfig("public", "DEFAULT_GROUP", "app.yaml")
		return ok && c == "v2"
	})
	content, digest, _ = s.LatestConfig("public", "DEFAULT_GROUP", "app.yaml")
	require.Equal(t, "v2", content)
	require.Equal(t, "bbb222", digest)

	// SeedConfig 不覆盖推送已更新的已知值（防回退竞态）
	s.SeedConfig("public", "DEFAULT_GROUP", "app.yaml", "v1", "aaa111")
	content, _, _ = s.LatestConfig("public", "DEFAULT_GROUP", "app.yaml")
	require.Equal(t, "v2", content)

	// 未订阅的 dataId：SeedConfig 为空操作
	s.SeedConfig("public", "DEFAULT_GROUP", "other.yaml", "x", "y")
	_, _, ok = s.LatestConfig("public", "DEFAULT_GROUP", "other.yaml")
	require.False(t, ok)

	// 退订：缓存随订阅一起失效
	require.NoError(t, s.UnsubscribeConfig("public", "", "app.yaml"))
	_, _, ok = s.LatestConfig("public", "DEFAULT_GROUP", "app.yaml")
	require.False(t, ok)
}

// TestSession_ConfigPushHook 推送钩子只在 digest 变化的推送被接受时触发。
func TestSession_ConfigPushHook(t *testing.T) {
	gw := &fakeGateway{}
	addr := strings.TrimPrefix(gw.start(t).URL, "http://")

	cfg := transport.DefaultWSConfig(addr)
	cfg.PingPeriod = time.Minute
	tp := transport.NewWS(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	require.NoError(t, tp.Dial(ctx))

	var hookCalls atomic.Int32
	s := New(ctx, tp, WithConfigPushHook(func(e ContentEvent) { hookCalls.Add(1) }))
	require.NoError(t, s.SubscribeConfig("public", "DEFAULT_GROUP", "app.yaml", "", func(e ContentEvent) {}))
	eventually(t, func() bool { return gw.subCount() >= 1 })

	gw.push(t, configPush("DEFAULT_GROUP", "app.yaml", "aaa", "v1"))
	gw.push(t, configPush("DEFAULT_GROUP", "app.yaml", "aaa", "v1"))
	gw.push(t, configPush("DEFAULT_GROUP", "app.yaml", "bbb", "v2"))
	eventually(t, func() bool { return hookCalls.Load() == 2 })
}
