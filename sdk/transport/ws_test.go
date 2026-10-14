package transport

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// eventually 每 10ms 轮询 cond，3s 超时即 Fatal（§11 时序纪律：禁止裸 sleep 断言）。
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

// wsRecorder 最小 WS 服务：记录连接，读到的帧全部 echo。
type wsRecorder struct {
	mu    sync.Mutex
	conns []*websocket.Conn
}

func (r *wsRecorder) add(c *websocket.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.conns = append(r.conns, c)
}

func (r *wsRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.conns)
}

func (r *wsRecorder) conn(i int) *websocket.Conn {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.conns[i]
}

func TestTransport_ReconnectAndReplay(t *testing.T) {
	rec := &wsRecorder{}
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c, err := up.Upgrade(w, req, nil)
		if err != nil {
			return
		}
		rec.add(c)
		for { // 保持连接：读到的帧全部 echo，供新连接可用性断言
			mt, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			_ = c.WriteMessage(mt, data)
		}
	}))
	defer srv.Close()

	cfg := DefaultWSConfig(strings.TrimPrefix(srv.URL, "http://"))
	cfg.BackoffMin = 50 * time.Millisecond // 短退避，加速测试
	cfg.BackoffMax = 200 * time.Millisecond
	cfg.PingPeriod = time.Minute // 测试内不做保活，避免空闲误判

	tp := NewWS(cfg)
	require.NoError(t, tp.Dial(context.Background()))

	var reconn atomic.Int32
	tp.OnReconnect(func() { reconn.Add(1) })

	// 服务端主动断开第一条连接 → 客户端应按退避重连
	eventually(t, func() bool { return rec.count() >= 1 })
	rec.conn(0).Close()

	eventually(t, func() bool { return rec.count() >= 2 })
	eventually(t, func() bool { return reconn.Load() == 1 }) // OnReconnect 恰好一次

	// 新连接上 Send/Recv echo 往返可用
	require.NoError(t, tp.Send(Message{Type: "probe", Data: []byte(`{}`)}))
	var roundTrip atomic.Bool
	eventually(t, func() bool {
		select {
		case m := <-tp.Recv():
			if m.Type == "probe" {
				roundTrip.Store(true)
			}
		default:
		}
		return roundTrip.Load()
	})

	// Close 幂等；关闭后 Send 报 ErrClosed
	require.NoError(t, tp.Close())
	require.NoError(t, tp.Close())
	require.ErrorIs(t, tp.Send(Message{Type: "late"}), ErrClosed)
}
