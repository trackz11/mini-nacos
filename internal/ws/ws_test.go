package ws

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/zelinw/mini-nacos/internal/config"
	"github.com/zelinw/mini-nacos/internal/configsvc"
	"github.com/zelinw/mini-nacos/internal/consensus"
	"github.com/zelinw/mini-nacos/internal/naming"
)

type fakeCons struct{ sm consensus.StateMachine }

func (f *fakeCons) Propose(_ context.Context, cmd consensus.Command) error { return f.sm.Apply(cmd) }
func (f *fakeCons) LeaderAddr() string                                     { return "fake" }
func (f *fakeCons) Close() error                                           { return nil }

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// newStack 组装最小生产形态：naming + configsvc（各自接 fakeCons）+ 网关，返回 ws://…/ws 地址。
func newStack(t *testing.T) (*Gateway, *naming.Service, *configsvc.Service, string) {
	t.Helper()
	log := discardLogger()
	hb := config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour}
	nSvc := naming.New(hb, nil, log)
	nSvc.BindConsensus(&fakeCons{sm: nSvc})
	cSvc := configsvc.New(log)
	cSvc.BindConsensus(&fakeCons{sm: cSvc})
	g := New(cSvc, nSvc, log)

	ts := httptest.NewServer(g.Handler())
	t.Cleanup(ts.Close)
	t.Cleanup(func() { g.Close() }) // Cleanup LIFO：先关网关再关 HTTP server
	wsURL := "ws" + strings.TrimPrefix(ts.URL, "http") + "/ws"
	return g, nSvc, cSvc, wsURL
}

func dial(t *testing.T, wsURL string) *websocket.Conn {
	t.Helper()
	c, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func sendFrame(t *testing.T, c *websocket.Conn, m Message) {
	t.Helper()
	require.NoError(t, c.SetWriteDeadline(time.Now().Add(2*time.Second)))
	require.NoError(t, c.WriteJSON(m))
}

// recvType 轮询读取直到出现目标类型帧（跳过其他帧）；单帧读超时 2s。
func recvType(t *testing.T, c *websocket.Conn, typ string) Message {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		require.NoError(t, c.SetReadDeadline(time.Now().Add(2*time.Second)))
		var m Message
		if err := c.ReadJSON(&m); err != nil {
			t.Fatalf("read frame %s: %v", typ, err)
		}
		if m.Type == typ {
			return m
		}
	}
	t.Fatalf("frame %s not received within 2s", typ)
	return Message{}
}

func mustData[T any](t *testing.T, m Message) T {
	t.Helper()
	var d T
	require.NoError(t, json.Unmarshal(m.Data, &d))
	return d
}

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

// TestWS_ConfigSubscribePush 配置订阅→差异推送→变更推送→删除推送全链路（§11）。
func TestWS_ConfigSubscribePush(t *testing.T) {
	_, _, cSvc, wsURL := newStack(t)
	ctx := context.Background()

	require.NoError(t, cSvc.Publish(ctx, configsvc.PublishInput{
		Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml", Content: "v1", Format: "yaml",
	}))
	c := dial(t, wsURL)

	// digest 为空 → 立即收到当前内容
	sendFrame(t, c, Message{Type: TypeConfigSubscribe, Seq: 1, Data: mustJSON(t, configSubData{
		Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml",
	})})
	m := recvType(t, c, TypeConfigPush)
	push := mustData[configPushData](t, m)
	require.Equal(t, "v1", push.Content)

	// 带相同 digest 订阅 → subscribe.ok（静默等待变更）
	sendFrame(t, c, Message{Type: TypeConfigSubscribe, Seq: 2, Data: mustJSON(t, configSubData{
		Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml", Digest: push.Digest,
	})})
	recvType(t, c, TypeSubscribeOK)

	// 发布 v2 → 收到新内容
	require.NoError(t, cSvc.Publish(ctx, configsvc.PublishInput{
		Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml", Content: "v2", Format: "yaml",
	}))
	push = mustData[configPushData](t, recvType(t, c, TypeConfigPush))
	require.Equal(t, "v2", push.Content)

	// 删除 → 收到空内容推送（客户端据此感知配置已删）
	require.NoError(t, cSvc.Delete(ctx, configsvc.Key{Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml"}))
	push = mustData[configPushData](t, recvType(t, c, TypeConfigPush))
	require.Empty(t, push.Content)
	require.Empty(t, push.Digest)
}

// TestWS_ServiceSubscribePush 服务订阅快照 + 变更推送 + 退订静默（§11）。
func TestWS_ServiceSubscribePush(t *testing.T) {
	_, nSvc, _, wsURL := newStack(t)
	ctx := context.Background()

	reg := func(port int) {
		require.NoError(t, nSvc.Register(ctx, naming.RegisterInput{
			Namespace: "public", ServiceName: "order-svc", IP: "10.0.0.1", Port: port, Weight: 1,
		}))
	}
	reg(8081)

	c := dial(t, wsURL)
	sendFrame(t, c, Message{Type: TypeServiceSubscribe, Seq: 1, Data: mustJSON(t, serviceSubData{
		Namespace: "public", ServiceName: "order-svc",
	})})
	sp := mustData[servicePushData](t, recvType(t, c, TypeServicePush))
	require.Len(t, sp.Instances, 1)

	// 新实例上线 → 全量列表推送
	reg(8082)
	sp = mustData[servicePushData](t, recvType(t, c, TypeServicePush))
	require.Len(t, sp.Instances, 2)

	// 退订后不再推送
	sendFrame(t, c, Message{Type: TypeServiceUnsubscribe, Seq: 2, Data: mustJSON(t, serviceSubData{
		Namespace: "public", ServiceName: "order-svc",
	})})
	recvType(t, c, TypeSubscribeOK)
	reg(8083)
	_ = c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
	var m Message
	err := c.ReadJSON(&m)
	require.Error(t, err, "no push expected after unsubscribe")
	require.Empty(t, m.Type)
}

// TestWS_UnknownFrame 未知帧返回 error 且不断连接。
func TestWS_UnknownFrame(t *testing.T) {
	_, _, _, wsURL := newStack(t)
	c := dial(t, wsURL)
	sendFrame(t, c, Message{Type: "bogus", Seq: 9})
	m := recvType(t, c, TypeError)
	e := mustData[errData](t, m)
	require.Equal(t, 400, e.Code)
	require.Contains(t, e.Message, "unknown frame type")
}

// TestWS_GatewayClose 关闭网关断开全部连接。
func TestWS_GatewayClose(t *testing.T) {
	g, _, _, wsURL := newStack(t)
	c := dial(t, wsURL)
	g.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		if _, _, err := c.ReadMessage(); err != nil {
			return // 连接已被服务端关闭
		}
	}
	t.Fatal("connection should be closed by gateway")
}

// TestConn_SlowConsumer outbound 缓冲满时断开该连接（单元级验证 §6.3 策略）。
func TestConn_SlowConsumer(t *testing.T) {
	g, _, _, _ := newStack(t)
	c := &conn{id: "slow", g: g, out: make(chan Message, 2), done: make(chan struct{})}
	for i := 0; i < 5; i++ {
		c.send(Message{Type: TypeConfigPush})
	}
	select {
	case <-c.done: // 已按慢消费者策略断开
	case <-time.After(time.Second):
		t.Fatal("slow consumer should be dropped")
	}
}

// TestWS_GrayPushByWhitelist 灰度：白名单内连接收 beta、名单外收正式版；转正后全员一致（design-m3 §7）。
func TestWS_GrayPushByWhitelist(t *testing.T) {
	_, _, cSvc, wsURL := newStack(t)
	ctx := context.Background()
	key := configsvc.Key{Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml"}

	require.NoError(t, cSvc.Publish(ctx, configsvc.PublishInput{
		Namespace: key.Namespace, Group: key.Group, DataID: key.DataID, Content: "main-v1",
	}))
	c := dial(t, wsURL)
	sendFrame(t, c, Message{Type: TypeConfigSubscribe, Seq: 1, Data: mustJSON(t, configSubData{
		Namespace: key.Namespace, Group: key.Group, DataID: key.DataID,
	})})
	push := mustData[configPushData](t, recvType(t, c, TypeConfigPush))
	require.Equal(t, "main-v1", push.Content)

	// 白名单不含本机（127.0.0.1）→ 事件推送仍给正式版
	require.NoError(t, cSvc.PublishBeta(ctx, key, "beta-v9", []string{"10.9.9.9"}))
	push = mustData[configPushData](t, recvType(t, c, TypeConfigPush))
	require.Equal(t, "main-v1", push.Content)

	// 白名单包含本机 → 推 beta
	require.NoError(t, cSvc.PublishBeta(ctx, key, "beta-v9", []string{"127.0.0.1"}))
	push = mustData[configPushData](t, recvType(t, c, TypeConfigPush))
	require.Equal(t, "beta-v9", push.Content)

	// 转正：全员收新正式版
	require.NoError(t, cSvc.BetaRelease(ctx, key))
	push = mustData[configPushData](t, recvType(t, c, TypeConfigPush))
	require.Equal(t, "beta-v9", push.Content)
	cfg, err := cSvc.Get(key.Namespace, key.Group, key.DataID)
	require.NoError(t, err)
	require.Nil(t, cfg.Gray)
}
