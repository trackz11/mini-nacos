package mininacos

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// httpHost 取 httptest 服务的 host:port（Client 地址形态）。
func httpHost(srv *httptest.Server) string {
	return strings.TrimPrefix(srv.URL, "http://")
}

// keepaliveWS 返回 /ws 处理器：升级后保活读，供 NewClient 建连。
func keepaliveWS(up websocket.Upgrader) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}
}

// writeConfigContent 返回一条最小配置 JSON 响应。
func writeConfigContent(w http.ResponseWriter, content string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(Config{
		Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml",
		Content: content, Digest: digestOf(content), Format: "text",
	})
}

// TestClient_WithToken token 非空时每个 HTTP 请求都应带 Authorization: Bearer 头。
func TestClient_WithToken(t *testing.T) {
	var mu sync.Mutex
	var auth string
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", keepaliveWS(websocket.Upgrader{}))
	mux.HandleFunc("GET /v1/cs/config", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		auth = r.Header.Get("Authorization")
		mu.Unlock()
		writeConfigContent(w, "with-token")
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c, err := NewClient(httpHost(srv), WithToken("t1"))
	require.NoError(t, err)
	defer c.Close()

	cfg, err := c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "app.yaml")
	require.NoError(t, err)
	require.Equal(t, "with-token", cfg.Content)

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, "Bearer t1", auth)
}

// TestClient_HTTPFailover503 当前地址恒 503（no leader）时应轮换到备份地址重试。
func TestClient_HTTPFailover503(t *testing.T) {
	up := websocket.Upgrader{}
	// 服务器 A：/ws 可建连，REST 恒 503
	muxA := http.NewServeMux()
	muxA.HandleFunc("GET /ws", keepaliveWS(up))
	muxA.HandleFunc("GET /v1/cs/config", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "no leader", http.StatusServiceUnavailable)
	})
	srvA := httptest.NewServer(muxA)
	defer srvA.Close()

	// 服务器 B：REST 正常返回配置
	muxB := http.NewServeMux()
	muxB.HandleFunc("GET /ws", keepaliveWS(up))
	muxB.HandleFunc("GET /v1/cs/config", func(w http.ResponseWriter, r *http.Request) {
		writeConfigContent(w, "from-b")
	})
	srvB := httptest.NewServer(muxB)
	defer srvB.Close()

	c, err := NewClient(httpHost(srvA), WithBackupServers(httpHost(srvB)))
	require.NoError(t, err)
	defer c.Close()

	cfg, err := c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "app.yaml")
	require.NoError(t, err)
	require.Equal(t, "from-b", cfg.Content)
}

// TestClient_HTTPFailoverNetError 首地址不可达（网络层错误）时应轮换到备份地址成功返回。
func TestClient_HTTPFailoverNetError(t *testing.T) {
	// 先占一个端口再释放，得到一个确定性的「死地址」
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadAddr := l.Addr().String()
	require.NoError(t, l.Close())

	mux := http.NewServeMux()
	mux.HandleFunc("GET /ws", keepaliveWS(websocket.Upgrader{}))
	mux.HandleFunc("GET /v1/cs/config", func(w http.ResponseWriter, r *http.Request) {
		writeConfigContent(w, "from-b")
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	c, err := NewClient(deadAddr, WithBackupServers(httpHost(srv)))
	require.NoError(t, err) // WS 拨号失败后应轮换到备份地址建连
	defer c.Close()

	cfg, err := c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "app.yaml")
	require.NoError(t, err)
	require.Equal(t, "from-b", cfg.Content)
}

// TestClient_TLS https（注册）与 wss（拨号）在可信 CA 下全链路可用（M7）。
func TestClient_TLS(t *testing.T) {
	var registered sync.Map // path → 是否带 Bearer（这里只验证到达）
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/ns/instance", func(w http.ResponseWriter, r *http.Request) {
		registered.Store("instance", true)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.Handle("GET /ws", keepaliveWS(websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}))
	ts := httptest.NewUnstartedServer(mux)
	ts.EnableHTTP2 = false
	ts.StartTLS()
	defer ts.Close()

	pool := x509.NewCertPool()
	pool.AddCert(ts.Certificate())
	addr := strings.TrimPrefix(ts.URL, "https://")

	c, err := NewClient(addr, WithTLSClient(&tls.Config{RootCAs: pool}))
	require.NoError(t, err)
	defer c.Close()

	require.NoError(t, c.Naming().Register(context.Background(), "order-svc", "10.0.0.1", 8080))
	_, reached := registered.Load("instance")
	require.True(t, reached, "https register must reach the TLS server")
}
