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
	"sync/atomic"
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

// fakeConfigServer 最小配置服务：/ws 订阅（可选订阅即推当前值），REST GET 返回当前值。
type fakeConfigServer struct {
	mu              sync.Mutex
	content         string
	conns           []*websocket.Conn
	dataIDs         []string     // 已订阅的 dataId（去重追加），publish 按它们推送
	writeMu         sync.Mutex   // 同一 conn 不允许并发写
	pushOnSubscribe bool         // 订阅时立即推当前值（默认开）
	httpGets        atomic.Int64 // /v1/cs/config 命中次数（验证 Get 的本地缓存行为）
}

func newFakeConfigServer(initial string) *fakeConfigServer {
	return &fakeConfigServer{content: initial, pushOnSubscribe: true}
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
			if frame.Type == "config.subscribe" {
				var d struct {
					DataID string `json:"dataId"`
				}
				_ = json.Unmarshal(frame.Data, &d)
				if d.DataID == "" {
					continue
				}
				f.mu.Lock()
				known := false
				for _, id := range f.dataIDs {
					if id == d.DataID {
						known = true
						break
					}
				}
				if !known {
					f.dataIDs = append(f.dataIDs, d.DataID)
				}
				f.mu.Unlock()
				if f.pushOnSubscribe { // 订阅即推当前内容
					f.pushTo(c, "public", "DEFAULT_GROUP", d.DataID)
				}
			}
		}
	})

	mux.HandleFunc("GET /v1/cs/config", func(w http.ResponseWriter, r *http.Request) {
		f.httpGets.Add(1)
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

// pushTo 向单条连接推指定坐标的当前内容。
func (f *fakeConfigServer) pushTo(c *websocket.Conn, namespace, group, dataID string) {
	f.mu.Lock()
	content := f.content
	f.mu.Unlock()
	frame, _ := json.Marshal(map[string]any{
		"type": "config.push",
		"seq":  0,
		"data": map[string]any{
			"namespace": namespace, "group": group, "dataId": dataID,
			"digest": digestOf(content), "content": content,
		},
	})
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	_ = c.WriteMessage(websocket.TextMessage, frame)
}

// publish 更新内容并向全部连接的全部已订阅 dataId 广播推送。
func (f *fakeConfigServer) publish(content string) {
	f.mu.Lock()
	f.content = content
	conns := append([]*websocket.Conn(nil), f.conns...)
	dataIDs := append([]string(nil), f.dataIDs...)
	f.mu.Unlock()
	for _, c := range conns {
		for _, id := range dataIDs {
			f.pushTo(c, "public", "DEFAULT_GROUP", id)
		}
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

	// 监听中 Get 直接返回推送维护的本地缓存（v2 已由推送到达），零 HTTP
	cfg, err := c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "app.yaml")
	require.NoError(t, err)
	require.Equal(t, "v2", cfg.Content)
	require.Equal(t, digestOf("v2"), cfg.Digest)
	require.Zero(t, fake.httpGets.Load())
}

// TestConfigGet_HttpWithoutListen 未监听的 dataId：Get 保持单次拉取语义，每次走 HTTP。
func TestConfigGet_HttpWithoutListen(t *testing.T) {
	fake := newFakeConfigServer("v1")
	srv := httptest.NewServer(fake.mux())
	defer srv.Close()

	c, err := NewClient(strings.TrimPrefix(srv.URL, "http://"))
	require.NoError(t, err)
	defer c.Close()

	for i := 0; i < 2; i++ {
		cfg, err := c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "unlistened.yaml")
		require.NoError(t, err)
		require.Equal(t, "v1", cfg.Content)
	}
	require.Equal(t, int64(2), fake.httpGets.Load(), "未监听的读取不应缓存，每次走 HTTP")
}

// TestConfigGet_SeedsCacheIntoListening Get 先于推送到达时：拉取结果播种进
// 会话缓存，后续 Get 命中缓存且内容随推送继续热更新。
func TestConfigGet_SeedsCacheIntoListening(t *testing.T) {
	fake := newFakeConfigServer("v1")
	fake.pushOnSubscribe = false // 关闭订阅即推：让首个 Get 确定性地先走 HTTP
	srv := httptest.NewServer(fake.mux())
	defer srv.Close()

	c, err := NewClient(strings.TrimPrefix(srv.URL, "http://"))
	require.NoError(t, err)
	defer c.Close()

	require.NoError(t, c.Config().Listen("public", "DEFAULT_GROUP", "seed.yaml", func(e ContentEvent) {}))

	// 首个 Get：缓存空 → 走 HTTP 一次并播种
	cfg, err := c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "seed.yaml")
	require.NoError(t, err)
	require.Equal(t, "v1", cfg.Content)
	require.EqualValues(t, 1, fake.httpGets.Load())

	// 服务端内容已变但未推送——Get 仍读本地缓存
	fake.mu.Lock()
	fake.content = "v2-should-not-leak"
	fake.mu.Unlock()
	cfg, err = c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "seed.yaml")
	require.NoError(t, err)
	require.Equal(t, "v1", cfg.Content, "监听中的 Get 读本地缓存，不受未订阅变更影响")
	require.EqualValues(t, 1, fake.httpGets.Load(), "播种后不再发 HTTP")

	// 推送到达 → 缓存热更新
	fake.publish("v3")
	require.Eventually(t, func() bool {
		cfg, _ := c.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "seed.yaml")
		return cfg.Content == "v3"
	}, 3*time.Second, 20*time.Millisecond)
	require.EqualValues(t, 1, fake.httpGets.Load(), "全程只应有首次那一次 HTTP")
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
