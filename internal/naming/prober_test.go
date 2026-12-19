package naming

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/trackz11/mini-nacos/internal/consensus"
)

// deadPort 返回一个已关闭的监听端口：对它发起 TCP 连接必然被拒（ECONNREFUSED）。
func deadPort(t *testing.T) (string, int) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().(*net.TCPAddr)
	require.NoError(t, l.Close())
	return "127.0.0.1", addr.Port
}

// serverAddr 解析 httptest URL 为 (host, port)。
func serverAddr(t *testing.T, url string) (string, int) {
	t.Helper()
	host, portStr, err := net.SplitHostPort(strings.TrimPrefix(url, "http://"))
	require.NoError(t, err)
	port, err := strconv.Atoi(portStr)
	require.NoError(t, err)
	return host, port
}

// findHealth 在 fakeCons 已提交命令中查找针对 key 的指定类型健康翻转 payload。
func findHealth(t *testing.T, fc *fakeCons, typ consensus.CommandType, key InstanceKey) HealthPayload {
	t.Helper()
	fc.mu.Lock()
	defer fc.mu.Unlock()
	for _, c := range fc.cmds {
		if c.Type != typ {
			continue
		}
		var p HealthPayload
		require.NoError(t, json.Unmarshal(c.Payload, &p))
		if p.Key == key {
			return p
		}
	}
	t.Fatalf("no %s command for %v in %d commands", typ, key, len(fc.cmds))
	return HealthPayload{}
}

// TestProber_FlipCommands 探测器翻转矩阵（M6，design-m6 §2.2）：死端口连续失败达
// UnhealthyAfter 判不健康（reason=probe）；http 500 与连接失败同判；活实例手动置
// 不健康后被探测复活（MarkHealthy{reason:"probe"}）；本就健康的实例不产生命令。
func TestProber_FlipCommands(t *testing.T) {
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer live.Close()
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) }))
	defer broken.Close()
	deadHost, deadPortNum := deadPort(t)
	liveHost, livePort := serverAddr(t, live.URL)
	brokenHost, brokenPort := serverAddr(t, broken.URL)

	svc, fc := newTestService(t, matrixHB())
	ctx := context.Background()

	liveKey := InstanceKey{Namespace: "public", ServiceName: "svc", IP: liveHost, Port: livePort}
	deadKey := InstanceKey{Namespace: "public", ServiceName: "svc", IP: deadHost, Port: deadPortNum}
	brokenKey := InstanceKey{Namespace: "public", ServiceName: "svc", IP: brokenHost, Port: brokenPort}
	require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc", IP: liveKey.IP, Port: liveKey.Port, Weight: 1, Persistent: true, Probe: "http"}))
	require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc", IP: deadKey.IP, Port: deadKey.Port, Weight: 1, Persistent: true})) // Probe 缺省 → tcp
	require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc", IP: brokenKey.IP, Port: brokenKey.Port, Weight: 1, Persistent: true, Probe: "http"}))

	p := newProber(ProbeConfig{Interval: time.Hour, Timeout: 500 * time.Millisecond, UnhealthyAfter: 2}, svc.reg, svc.propose)
	p.SetEnabled(true)

	// 第 1 轮：死目标 fails=1 未达阈值；活实例健康不产生命令
	p.checkAll()
	require.False(t, fc.hasType("MarkUnhealthy"), "first failure must not flip yet")
	require.False(t, fc.hasType("MarkHealthy"), "healthy instance must not be re-marked")

	// 第 2 轮：fails=2 达到 UnhealthyAfter → MarkUnhealthy{reason:"probe"}
	p.checkAll()
	require.True(t, fc.hasType("MarkUnhealthy"))
	deadFlip := findHealth(t, fc, consensus.CmdMarkUnhealthy, deadKey)
	require.False(t, deadFlip.Healthy)
	require.Equal(t, "probe", deadFlip.Reason)
	brokenFlip := findHealth(t, fc, consensus.CmdMarkUnhealthy, brokenKey) // http 500 分支同判不健康
	require.False(t, brokenFlip.Healthy)
	require.Equal(t, "probe", brokenFlip.Reason)
	require.False(t, fc.hasType("MarkHealthy"))

	// 手动把活实例置为不健康，下一轮探测复活
	require.NoError(t, svc.Apply(cmdFor(t, liveKey, consensus.CmdMarkUnhealthy)))
	_, ok := svc.reg.get(liveKey)
	require.True(t, ok)
	p.checkAll()
	revived := findHealth(t, fc, consensus.CmdMarkHealthy, liveKey)
	require.True(t, revived.Healthy)
	require.Equal(t, "probe", revived.Reason)
}

// TestProber_StartCloseLifecycle Start 幂等、Close 幂等；Close 后循环退出不泄漏。
func TestProber_StartCloseLifecycle(t *testing.T) {
	svc, _ := newTestService(t, matrixHB())
	p := newProber(ProbeConfig{Interval: time.Hour}, svc.reg, svc.propose)
	p.Start(context.Background())
	p.Start(context.Background()) // 幂等
	p.Close()
	p.Close() // 幂等
}

// TestService_ProbeWiring 走 Service 全链路：SetProbeConfig 在 Start 前覆盖默认参数，
// 探测循环按周期把死端口的持久实例翻转为不健康。
func TestService_ProbeWiring(t *testing.T) {
	svc, fc := newTestService(t, matrixHB())
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	svc.SetProbeConfig(ProbeConfig{Interval: 20 * time.Millisecond, Timeout: 200 * time.Millisecond, UnhealthyAfter: 2}) // Start 前调用
	svc.Start(ctx)
	svc.SetProbeEnabled(true)

	host, port := deadPort(t)
	key := InstanceKey{Namespace: "public", ServiceName: "svc", IP: host, Port: port}
	require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc", IP: key.IP, Port: key.Port, Weight: 1, Persistent: true}))

	eventually(t, 3*time.Second, "probe loop should flip dead persistent instance unhealthy", func() bool {
		_, h := instCount(t, svc)
		return h == 0
	})
	require.Equal(t, "probe", findHealth(t, fc, consensus.CmdMarkUnhealthy, key).Reason)
	require.NoError(t, svc.Beat(key), "beat on persistent instance is a no-op returning OK")

	// 领导权切换：关掉探测（后续翻转停止；实例已不健康，本就不再重复翻转）
	svc.SetProbeEnabled(false)
}
