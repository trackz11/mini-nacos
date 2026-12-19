package bootstrap

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/trackz11/mini-nacos/internal/config"
	"github.com/trackz11/mini-nacos/internal/naming"
)

func testConfig(t *testing.T, dataDir string, hb config.HeartbeatConfig) *config.Config {
	t.Helper()
	return &config.Config{
		Port:      18848,
		DataDir:   dataDir,
		NodeID:    "test",
		WALSync:   "always",
		WALSyncMs: 200,
		LogLevel:  "error",
		Heartbeat: hb,
	}
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func registerTwo(t *testing.T, svc *naming.Service) {
	t.Helper()
	ctx := context.Background()
	for _, port := range []int{8081, 8082} {
		require.NoError(t, svc.Register(ctx, naming.RegisterInput{
			Namespace: "public", ServiceName: "order-svc", IP: "10.0.0.1", Port: port, Weight: 1,
		}))
	}
}

func count(t *testing.T, svc *naming.Service) int {
	t.Helper()
	r, err := svc.ListInstances("public", "order-svc", false)
	if err != nil {
		// 服务随最后一个实例移除而消失，视为 0
		require.ErrorIs(t, err, naming.ErrServiceNotFound)
		return 0
	}
	return r.Count
}

// TestRestart_ZombieCleanup 重启后 WAL 重放恢复注册表，僵尸实例在 EvictAfter 内
// 被巡检自动摘除（§6 僵尸语义、§11 集成用例）。
func TestRestart_ZombieCleanup(t *testing.T) {
	dir := t.TempDir()
	// TTL 拉到 500ms/1s：第一阶段注册+关闭在毫秒级完成，不会触发巡检命令；
	// 第二阶段僵尸先可见、约 1.3s 内被清理。
	hb := config.HeartbeatConfig{LeaseTTL: 500 * time.Millisecond, EvictAfter: 1 * time.Second, CheckEvery: 100 * time.Millisecond}
	ctx := context.Background()

	a1, err := buildApp(ctx, testConfig(t, dir, hb), discardLogger())
	require.NoError(t, err)
	registerTwo(t, a1.svc)
	require.Equal(t, 2, count(t, a1.svc))
	a1.close() // 模拟进程终止：WAL 里只有两条 Register

	a2, err := buildApp(ctx, testConfig(t, dir, hb), discardLogger())
	require.NoError(t, err)
	require.Equal(t, 2, count(t, a2.svc), "zombie instances should be replayed from WAL")

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if count(t, a2.svc) == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	require.Equal(t, 0, count(t, a2.svc), "zombies must be evicted within EvictAfter")
	a2.close()
}

// freePort 找一个空闲端口（测试专用，存在微小竞争窗口，本机测试可接受）。
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	return port
}

// TestRun_FullStack 走 Run 的完整装配：HTTP 起停、注册、优雅退出、重启恢复。
func TestRun_FullStack(t *testing.T) {
	dir := t.TempDir()
	cfg := testConfig(t, dir, config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour})
	cfg.Port = freePort(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()

	base := fmt.Sprintf("http://127.0.0.1:%d", cfg.Port)
	deadline := time.Now().Add(3 * time.Second)
	healthy := false
	for time.Now().Before(deadline) && !healthy {
		resp, err := http.Get(base + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			healthy = resp.StatusCode == http.StatusOK
		}
		time.Sleep(50 * time.Millisecond)
	}
	require.True(t, healthy, "server should become healthy")

	body := `{"serviceName":"order-svc","ip":"10.0.0.1","port":8080}`
	resp, err := http.Post(base+"/v1/ns/instance", "application/json", strings.NewReader(body))
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	cancel()
	select {
	case err := <-done:
		require.NoError(t, err, "graceful shutdown should return nil")
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not return after ctx cancel")
	}

	// 同一 DataDir 重启：WAL 重放恢复实例（TTL 为小时级，实例保留）
	a2, err := buildApp(context.Background(), cfg, discardLogger())
	require.NoError(t, err)
	require.Equal(t, 1, count(t, a2.svc))
	a2.close()
}
