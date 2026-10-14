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

	"github.com/zelinw/mini-nacos/sdk/transport"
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
