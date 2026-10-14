package mininacos

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
)

// digestOf 内容指纹：SHA-256 hex（与服务端一致，SDK 只透传比对）。
func digestOf(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// fakeConfigServer 最小配置服务：/ws 订阅即推当前值，REST GET 返回当前值。
type fakeConfigServer struct {
	mu      sync.Mutex
	content string
	conns   []*websocket.Conn
	writeMu sync.Mutex // 同一 conn 不允许并发写
}

func newFakeConfigServer(initial string) *fakeConfigServer {
	return &fakeConfigServer{content: initial}
}

func (f *fakeConfigServer) mux() *http.ServeMux {
	up := websocket.Upgrader{}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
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
			var frame struct {
				Type string          `json:"type"`
				Data json.RawMessage `json:"data"`
			}
			if json.Unmarshal(data, &frame) != nil {
				continue
			}
			if frame.Type == "config.subscribe" { // 订阅即推当前内容
				f.pushTo(c)
			}
		}
	})

	mux.HandleFunc("GET /v1/cs/config", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		content := f.content
		f.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Config{
			Namespace: r.URL.Query().Get("namespace"),
			Group:     r.URL.Query().Get("group"),
			DataID:    r.URL.Query().Get("dataId"),
			Content:   content,
			Digest:    digestOf(content),
			Format:    "text",
		})
	})
	return mux
}

// pushTo 向单条连接推当前内容。
func (f *fakeConfigServer) pushTo(c *websocket.Conn) {
	f.mu.Lock()
	content := f.content
	f.mu.Unlock()
	frame, _ := json.Marshal(map[string]any{
		"type": "config.push",
		"seq":  0,
		"data": map[string]any{
			"namespace": "public", "group": "DEFAULT_GROUP", "dataId": "app.yaml",
			"digest": digestOf(content), "content": content,
		},
	})
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	_ = c.WriteMessage(websocket.TextMessage, frame)
}

// publish 更新内容并向全部连接广播推送。
func (f *fakeConfigServer) publish(content string) {
	f.mu.Lock()
	f.content = content
	conns := append([]*websocket.Conn(nil), f.conns...)
	f.mu.Unlock()
	for _, c := range conns {
		f.pushTo(c)
	}
}

func TestConfigListen_HotUpdate(t *testing.T) {
	fake := newFakeConfigServer("v1")
	srv := httptest.NewServer(fake.mux())
	defer srv.Close()

	c, err := NewClient(strings.TrimPrefix(srv.URL, "http://"))
	require.NoError(t, err)
	defer c.Close()

	events := make(chan ContentEvent, 16)
	require.NoError(t, c.Config().Listen("public", "DEFAULT_GROUP", "app.yaml", func(e ContentEvent) {
		events <- e
	}))

	// 订阅即收到当前内容
	first := recvEvent(t, events, 3*time.Second)
	require.Equal(t, "v1", first.Content)
	require.Equal(t, digestOf("v1"), first.Digest)
	require.Equal(t, "app.yaml", first.DataID)

	// Publish v2 → 1s 内回调收到新内容
	fake.publish("v2")
	second := recvEvent(t, events, time.Second)
	require.Equal(t, "v2", second.Content)
	require.Equal(t, digestOf("v2"), second.Digest)

	// 重复 Listen 同一 dataId：替换回调并重放订阅（新回调收到当前内容）
	events2 := make(chan ContentEvent, 16)
	require.NoError(t, c.Config().Listen("public", "", "app.yaml", func(e ContentEvent) {
		events2 <- e
	}))
	replayed := recvEvent(t, events2, 3*time.Second)
	require.Equal(t, "v2", replayed.Content)
	require.Empty(t, events, "旧回调应已被替换，不再收到事件")

	// Get 走 HTTP 单次拉取
	cfg, err := c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "app.yaml")
	require.NoError(t, err)
	require.Equal(t, "v2", cfg.Content)
	require.Equal(t, digestOf("v2"), cfg.Digest)
}

// recvEvent 在时限内等待一个事件，超时 Fatal。
func recvEvent(t *testing.T, ch <-chan ContentEvent, within time.Duration) ContentEvent {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		select {
		case e := <-ch:
			return e
		default:
			time.Sleep(10 * time.Millisecond)
		}
	}
	t.Fatal("no config event within deadline")
	return ContentEvent{}
}
