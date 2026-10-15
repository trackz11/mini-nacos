package transport

import (
	"context"
	"net"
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

// TestTransport_TokenQuery Token 非空时拨号 URL 应携带 ?token= 查询参数。
func TestTransport_TokenQuery(t *testing.T) {
	tokens := make(chan string, 1)
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		tokens <- req.URL.Query().Get("token")
		c, err := up.Upgrade(w, req, nil)
		if err != nil {
			return
		}
		for { // 保持连接
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	cfg := DefaultWSConfig(strings.TrimPrefix(srv.URL, "http://"))
	cfg.Token = "t123"
	cfg.PingPeriod = time.Minute // 测试内不做保活，避免空闲误判

	require.NoError(t, NewWS(cfg).Dial(context.Background()))
	select {
	case got := <-tokens:
		require.Equal(t, "t123", got)
	case <-time.After(3 * time.Second):
		t.Fatal("token not received within 3s")
	}
}

// TestTransport_ClientQuery ClientName 非空时拨号 URL 应携带 ?client= 查询参数
// （与 Token 可同时存在）。
func TestTransport_ClientQuery(t *testing.T) {
	queries := make(chan string, 1)
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		queries <- "client=" + q.Get("client") + ",token=" + q.Get("token")
		c, err := up.Upgrade(w, req, nil)
		if err != nil {
			return
		}
		for { // 保持连接
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer srv.Close()

	cfg := DefaultWSConfig(strings.TrimPrefix(srv.URL, "http://"))
	cfg.Token = "t123"
	cfg.ClientName = "order-svc"
	cfg.PingPeriod = time.Minute // 测试内不做保活，避免空闲误判

	require.NoError(t, NewWS(cfg).Dial(context.Background()))
	select {
	case got := <-queries:
		require.Equal(t, "client=order-svc,token=t123", got)
	case <-time.After(3 * time.Second):
		t.Fatal("client query not received within 3s")
	}
}

// TestTransport_DialFailover 首地址不可达时应换下一个地址建连，成功后粘住。
func TestTransport_DialFailover(t *testing.T) {
	// 先占一个端口再释放，得到一个确定性的「死地址」
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadAddr := l.Addr().String()
	require.NoError(t, l.Close())

	up := websocket.Upgrader{}
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c, err := up.Upgrade(w, req, nil)
		if err != nil {
			return
		}
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer live.Close()
	liveAddr := strings.TrimPrefix(live.URL, "http://")

	pick := NewServers(deadAddr, liveAddr)
	cfg := DefaultWSConfig("") // Servers 非 nil 时 Addr 被忽略
	cfg.Servers = pick
	cfg.PingPeriod = time.Minute

	require.NoError(t, NewWS(cfg).Dial(context.Background()))
	require.Equal(t, liveAddr, pick.Current())
}
