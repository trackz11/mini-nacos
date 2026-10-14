package mininacos

import (
	"context"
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

// fakeNacos 最小服务端：REST naming 端点 + /ws 升级（不 import internal）。
type fakeNacos struct {
	mu        sync.Mutex
	registers int
	beats     int
	deletes   int
	beat404   bool
	lastReg   instancePayload
}

func (f *fakeNacos) mux() *http.ServeMux {
	up := websocket.Upgrader{}
	mux := http.NewServeMux()

	mux.HandleFunc("POST /v1/ns/instance", func(w http.ResponseWriter, r *http.Request) {
		var p instancePayload
		_ = json.NewDecoder(r.Body).Decode(&p)
		f.mu.Lock()
		f.registers++
		f.lastReg = p
		f.mu.Unlock()
		writeOKJSON(w)
	})
	mux.HandleFunc("PUT /v1/ns/beat", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.beats++
		notFound := f.beat404
		f.mu.Unlock()
		if notFound {
			http.Error(w, `{"code":404,"message":"instance not found"}`, http.StatusNotFound)
			return
		}
		writeOKJSON(w)
	})
	mux.HandleFunc("DELETE /v1/ns/instance", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.deletes++
		f.mu.Unlock()
		writeOKJSON(w)
	})
	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		for { // 保持连接，丢弃入站帧
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	})
	return mux
}

func writeOKJSON(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]bool{"ok": true})
}

func (f *fakeNacos) counts() (registers, beats, deletes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.registers, f.beats, f.deletes
}

// lastRegister 返回最近一次注册请求体。
func (f *fakeNacos) lastRegister() instancePayload {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastReg
}

func (f *fakeNacos) setBeat404(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.beat404 = v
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

// assertStable 在窗口期内每 10ms 复查 cond（断言「不再发生」类事实）。
func assertStable(t *testing.T, window time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		require.True(t, cond(), msg)
		time.Sleep(10 * time.Millisecond)
	}
}

func TestNaming_AutoHeartbeatAndReregister(t *testing.T) {
	fake := &fakeNacos{}
	srv := httptest.NewServer(fake.mux())
	defer srv.Close()

	c, err := NewClient(strings.TrimPrefix(srv.URL, "http://"),
		WithHeartbeatInterval(50*time.Millisecond))
	require.NoError(t, err)
	defer c.Close()

	require.NoError(t, c.Naming().Register(context.Background(),
		"order-svc", "10.0.0.1", 8001, WithWeight(2), WithMetadata(map[string]string{"v": "1"})))

	registers, _, _ := fake.counts()
	require.Equal(t, 1, registers)
	require.Equal(t, float64(2), fake.lastRegister().Weight)
	require.Equal(t, "1", fake.lastRegister().Metadata["v"])
	eventually(t, func() bool { _, b, _ := fake.counts(); return b >= 2 }) // 心跳在跑

	// 服务端丢实例：下一次 Beat 404 → SDK 自动重注册
	fake.setBeat404(true)
	eventually(t, func() bool {
		r, _, _ := fake.counts()
		return r >= 2
	})

	// Deregister：停止心跳 + 注销
	require.NoError(t, c.Naming().Deregister(context.Background(), "order-svc", "10.0.0.1", 8001))
	eventually(t, func() bool { _, _, d := fake.counts(); return d >= 1 })
	_, beatsAtStop, _ := fake.counts()
	assertStable(t, 300*time.Millisecond, func() bool { // 6 个心跳周期无新增 beat
		_, b, _ := fake.counts()
		return b == beatsAtStop
	}, "Deregister 后心跳应停止")
}
