package naming

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/trackz11/mini-nacos/internal/config"
)

func fastHB() config.HeartbeatConfig {
	// §11 推荐的亚秒参数：150ms 判不健康、300ms 摘除、50ms 巡检一轮
	return config.HeartbeatConfig{LeaseTTL: 150 * time.Millisecond, EvictAfter: 300 * time.Millisecond, CheckEvery: 50 * time.Millisecond}
}

func instCount(t *testing.T, svc *Service) (int, int) {
	t.Helper()
	r, err := svc.ListInstances("public", "svc", false)
	if err != nil {
		return 0, 0 // 服务随最后一个实例移除而消失，视为 0
	}
	return r.Count, r.HealthyCount
}

// TestLease_Transitions 实例经历 健康 → 不健康 → 摘除，且翻转命令由巡检产生。
func TestLease_Transitions(t *testing.T) {
	svc, fc := newTestService(t, fastHB())
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	svc.Start(ctx)

	require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc", IP: "10.0.0.1", Port: 8080, Weight: 1}))
	count, healthy := instCount(t, svc)
	require.Equal(t, 1, count)
	require.Equal(t, 1, healthy)

	eventually(t, 3*time.Second, "instance should become unhealthy", func() bool {
		c, h := instCount(t, svc)
		return c == 1 && h == 0
	})
	require.True(t, fc.hasType("MarkUnhealthy"), "expect MarkUnhealthy proposed by ttl check")

	eventually(t, 3*time.Second, "instance should be evicted", func() bool {
		c, _ := instCount(t, svc)
		return c == 0
	})
	require.True(t, fc.hasType("Evict"), "expect Evict proposed by ttl check")
}

// TestLease_RenewContinue 持续心跳的实例保持健康不被摘除。
func TestLease_RenewContinue(t *testing.T) {
	svc, _ := newTestService(t, fastHB())
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	svc.Start(ctx)

	key := InstanceKey{Namespace: "public", ServiceName: "svc", IP: "10.0.0.2", Port: 8080}
	require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc", IP: key.IP, Port: key.Port, Weight: 1}))

	// 以 60ms 间隔续约 500ms，覆盖多个巡检周期
	for i := 0; i < 8; i++ {
		require.NoError(t, svc.Beat(key))
		time.Sleep(60 * time.Millisecond)
	}
	c, h := instCount(t, svc)
	require.Equal(t, 1, c)
	require.Equal(t, 1, h)
}

// TestLease_RenewNotFound 未知实例心跳返回 ErrInstanceNotFound。
func TestLease_RenewNotFound(t *testing.T) {
	svc, _ := newTestService(t, fastHB())
	err := svc.Beat(InstanceKey{Namespace: "public", ServiceName: "svc", IP: "10.9.9.9", Port: 1})
	require.ErrorIs(t, err, ErrInstanceNotFound)
}

// TestBeat_Revive 不健康实例收到心跳后经 MarkHealthy 命令复活。
func TestBeat_Revive(t *testing.T) {
	hb := fastHB()
	hb.EvictAfter = 10 * time.Second // 拉长摘除窗口，专注复活路径
	svc, fc := newTestService(t, hb)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	svc.Start(ctx)

	key := InstanceKey{Namespace: "public", ServiceName: "svc", IP: "10.0.0.3", Port: 8080}
	require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc", IP: key.IP, Port: key.Port, Weight: 1}))

	eventually(t, 3*time.Second, "instance should become unhealthy first", func() bool {
		_, h := instCount(t, svc)
		return h == 0
	})

	require.NoError(t, svc.Beat(key))
	eventually(t, 3*time.Second, "instance should revive after beat", func() bool {
		_, h := instCount(t, svc)
		return h == 1
	})
	require.True(t, fc.hasType("MarkHealthy"), "expect MarkHealthy proposed by beat")
}
