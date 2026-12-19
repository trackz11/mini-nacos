package bootstrap

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/internal/config"
	mininacos "github.com/trackz11/mini-nacos/sdk/mininacos"
)

// TestM2_RestartReconnect 全栈集成（design-m2 §11）：SDK 在跑时重启 server，
// 断言自动重连、配置热更新恢复、实例注册表经 WAL 重放后由心跳续命。
func TestM2_RestartReconnect(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir, config.HeartbeatConfig{
		LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour,
	})
	cfg.Port = freePort(t)
	addr := fmt.Sprintf("127.0.0.1:%d", cfg.Port)
	base := "http://" + addr

	pub := func(content string) {
		body := fmt.Sprintf(`{"namespace":"public","group":"DEFAULT_GROUP","dataId":"app.yaml","content":%q}`, content)
		resp, err := http.Post(base+"/v1/cs/config", "application/json", strings.NewReader(body))
		require.NoError(t, err)
		_ = resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	// ---- 第一段：起服务 + SDK 全功能在跑 ----
	ctx1, stop1 := context.WithCancel(context.Background())
	done1 := make(chan error, 1)
	go func() { done1 <- Run(ctx1, cfg) }()
	waitHealthy(t, cfg.Port)

	client, err := mininacos.NewClient(addr,
		mininacos.WithHeartbeatInterval(100*time.Millisecond),
		mininacos.WithBackoff(50*time.Millisecond, 300*time.Millisecond),
	)
	require.NoError(t, err)

	var mu sync.Mutex
	gotContent := ""
	require.NoError(t, client.Config().Listen("public", "DEFAULT_GROUP", "app.yaml", func(e mininacos.ContentEvent) {
		mu.Lock()
		gotContent = e.Content
		mu.Unlock()
	}))

	// SDK 用后台 ctx：客户端生命周期与 server 的 ctx 解耦
	require.NoError(t, client.Naming().Register(context.Background(), "order-svc", "10.0.0.1", 8090))

	var instCount int
	_, err = client.Naming().Subscribe(context.Background(), "order-svc", func(ins []mininacos.Instance) {
		mu.Lock()
		instCount = len(ins)
		mu.Unlock()
	})
	require.NoError(t, err)

	pub("v1")
	eventually(t, 5*time.Second, "config v1 via listen", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return gotContent == "v1"
	})
	eventually(t, 5*time.Second, "service push with 1 instance", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return instCount == 1
	})

	// ---- 第二段：重启 server，SDK 退避重连 ----
	stop1()
	select {
	case err := <-done1:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("server did not stop")
	}

	ctx2, stop2 := context.WithCancel(context.Background())
	t.Cleanup(stop2)
	done2 := make(chan error, 1)
	go func() { done2 <- Run(ctx2, cfg) }()
	waitHealthy(t, cfg.Port)

	// 重连后：发布 v2 → Listen 回调收到（证明重连 + 订阅重放 + 差异推送）
	pub("v2")
	eventually(t, 15*time.Second, "config v2 after reconnect", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return gotContent == "v2"
	})
	// 实例经 WAL 重放恢复（僵尸），SDK 心跳持续续约 → 订阅恢复 count=1
	eventually(t, 15*time.Second, "instance replayed and alive", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return instCount == 1
	})

	_ = client.Close()
	pub("v3") // 关闭后不应再影响断言
	time.Sleep(200 * time.Millisecond)
	mu.Lock()
	require.Equal(t, "v2", gotContent, "no push expected after client close")
	mu.Unlock()
}

func waitHealthy(t *testing.T, port int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/healthz", port))
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("server on port %d not healthy in 5s", port)
}

func eventually(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}
