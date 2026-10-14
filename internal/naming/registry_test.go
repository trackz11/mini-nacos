package naming

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zelinw/mini-nacos/internal/config"
	"github.com/zelinw/mini-nacos/internal/consensus"
)

// 巡检不干扰矩阵测试：TTL 拉到小时级且不 Start。
func matrixHB() config.HeartbeatConfig {
	return config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour}
}

func matrixKey() InstanceKey {
	return InstanceKey{Namespace: "public", ServiceName: "svc", IP: "10.0.0.1", Port: 8080}
}

func registerCmd(t *testing.T) consensus.Command {
	t.Helper()
	inst := Instance{
		Namespace: "public", ServiceName: "svc", IP: "10.0.0.1", Port: 8080,
		Weight: 1, RegisteredAt: time.Unix(1000, 0),
	}
	cmd, err := consensus.NewCommand(consensus.CmdRegister, RegisterPayload{Instance: inst})
	require.NoError(t, err)
	return cmd
}

func cmdFor(t *testing.T, key InstanceKey, typ consensus.CommandType) consensus.Command {
	t.Helper()
	var v any
	switch typ {
	case consensus.CmdRegister:
		v = RegisterPayload{Instance: Instance{Namespace: key.Namespace, ServiceName: key.ServiceName, IP: key.IP, Port: key.Port, Weight: 1, RegisteredAt: time.Unix(1000, 0)}}
	case consensus.CmdDeregister:
		v = DeregisterPayload{Key: key}
	case consensus.CmdMarkUnhealthy:
		v = HealthPayload{Key: key, Healthy: false, Reason: "ttl"}
	case consensus.CmdMarkHealthy:
		v = HealthPayload{Key: key, Healthy: true, Reason: "beat"}
	case consensus.CmdEvict:
		v = EvictPayload{Key: key, Reason: "ttl"}
	}
	cmd, err := consensus.NewCommand(typ, v)
	require.NoError(t, err)
	return cmd
}

// TestApply_IdempotentMatrix 表驱动覆盖 §7.2 矩阵：5 命令 × 3 初态，
// 每格连打两次，断言终态一致且事件次数与矩阵「发」列吻合。
func TestApply_IdempotentMatrix(t *testing.T) {
	const (
		miss      = "missing"
		healthy   = "healthy"
		unhealthy = "unhealthy"
	)
	cases := []struct {
		name        string
		init        string
		cmd         consensus.CommandType
		wantExists  bool
		wantHealthy bool
		wantEvents  int
	}{
		// Register 对三种初态都是「覆盖 + 回到健康」，按矩阵每次落地都发事件，
		// 因此双重 Apply 预期 2 个事件；其余命令第二次落地为 no-op，预期 1 个。
		{"register/missing", miss, consensus.CmdRegister, true, true, 2},
		{"register/healthy", healthy, consensus.CmdRegister, true, true, 2},
		{"register/unhealthy", unhealthy, consensus.CmdRegister, true, true, 2},
		{"deregister/missing", miss, consensus.CmdDeregister, false, false, 0},
		{"deregister/healthy", healthy, consensus.CmdDeregister, false, false, 1},
		{"deregister/unhealthy", unhealthy, consensus.CmdDeregister, false, false, 1},
		{"markUnhealthy/missing", miss, consensus.CmdMarkUnhealthy, false, false, 0},
		{"markUnhealthy/healthy", healthy, consensus.CmdMarkUnhealthy, true, false, 1},
		{"markUnhealthy/unhealthy", unhealthy, consensus.CmdMarkUnhealthy, true, false, 0},
		{"markHealthy/missing", miss, consensus.CmdMarkHealthy, false, false, 0},
		{"markHealthy/healthy", healthy, consensus.CmdMarkHealthy, true, true, 0},
		{"markHealthy/unhealthy", unhealthy, consensus.CmdMarkHealthy, true, true, 1},
		{"evict/missing", miss, consensus.CmdEvict, false, false, 0},
		{"evict/healthy", healthy, consensus.CmdEvict, false, false, 1},
		{"evict/unhealthy", unhealthy, consensus.CmdEvict, false, false, 1},
	}
	key := matrixKey()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, _ := newTestService(t, matrixHB())
			switch tc.init {
			case healthy:
				require.NoError(t, svc.Apply(registerCmd(t)))
			case unhealthy:
				require.NoError(t, svc.Apply(registerCmd(t)))
				require.NoError(t, svc.Apply(cmdFor(t, key, consensus.CmdMarkUnhealthy)))
			}

			var mu sync.Mutex
			n := 0
			svc.Subscribe(func(ChangeEvent) { mu.Lock(); n++; mu.Unlock() })

			// 幂等：同一命令连打两次
			require.NoError(t, svc.Apply(cmdFor(t, key, tc.cmd)))
			require.NoError(t, svc.Apply(cmdFor(t, key, tc.cmd)))

			inst, ok := svc.reg.get(key)
			if tc.wantExists {
				require.True(t, ok, "instance should exist")
				require.Equal(t, tc.wantHealthy, inst.Healthy)
			} else {
				require.False(t, ok, "instance should not exist")
			}

			eventually(t, time.Second, "event count", func() bool {
				mu.Lock()
				defer mu.Unlock()
				return n == tc.wantEvents
			})
			time.Sleep(80 * time.Millisecond) // 静默期：确认没有多余事件
			mu.Lock()
			require.Equal(t, tc.wantEvents, n, "unexpected extra events")
			mu.Unlock()
		})
	}
}

func TestApply_UnknownCommand(t *testing.T) {
	svc, _ := newTestService(t, matrixHB())
	err := svc.Apply(consensus.Command{Type: "Bogus"})
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown command type")
}

// TestList_SortedAndPaginated 查询排序与分页；最后一个实例移除后服务随之消失。
func TestList_SortedAndPaginated(t *testing.T) {
	svc, _ := newTestService(t, matrixHB())
	ctx := context.Background()
	for _, ip := range []string{"10.0.0.3", "10.0.0.1", "10.0.0.2"} {
		require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc-a", IP: ip, Port: 8080, Weight: 1}))
	}
	require.NoError(t, svc.Register(ctx, RegisterInput{Namespace: "public", ServiceName: "svc-b", IP: "10.0.1.1", Port: 9090, Weight: 1}))

	res, err := svc.ListInstances("public", "svc-a", false)
	require.NoError(t, err)
	require.Len(t, res.Instances, 3)
	require.Equal(t, []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"},
		[]string{res.Instances[0].IP, res.Instances[1].IP, res.Instances[2].IP}, "instances must be sorted by key")

	names, total := svc.ListServices("public", 0, 0)
	require.Equal(t, 2, total)
	require.Equal(t, []string{"svc-a", "svc-b"}, names)

	paged, _ := svc.ListServices("public", 1, 1)
	require.Equal(t, []string{"svc-b"}, paged)

	// 注销 svc-b 唯一实例后服务消失
	require.NoError(t, svc.Deregister(ctx, InstanceKey{Namespace: "public", ServiceName: "svc-b", IP: "10.0.1.1", Port: 9090}))
	_, err = svc.ListInstances("public", "svc-b", false)
	require.ErrorIs(t, err, ErrServiceNotFound)
	_, total = svc.ListServices("public", 0, 0)
	require.Equal(t, 1, total)
}

// TestChangeEvent_SortedAndSuppressed 事件实例按 Key 排序；重放期间发布被抑制。
func TestChangeEvent_SortedAndSuppressed(t *testing.T) {
	svc, _ := newTestService(t, matrixHB())
	events := make(chan ChangeEvent, 16)
	svc.Subscribe(func(ev ChangeEvent) { events <- ev })

	for _, ip := range []string{"10.0.0.3", "10.0.0.1", "10.0.0.2"} {
		require.NoError(t, svc.Register(context.Background(), RegisterInput{Namespace: "public", ServiceName: "svc", IP: ip, Port: 8080, Weight: 1}))
	}

	var last ChangeEvent
	eventually(t, time.Second, "receive events", func() bool {
		for {
			select {
			case ev := <-events:
				last = ev
				if len(ev.Instances) == 3 {
					return true
				}
			default:
				return false
			}
		}
	})
	require.Equal(t, []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"},
		[]string{last.Instances[0].IP, last.Instances[1].IP, last.Instances[2].IP})

	// 重放期间：Apply 照常生效，但事件不发布。用独立服务名做哨兵——
	// 重放前的旧事件经各自 goroutine 送达、顺序无保证，可能滞后到达，不能当作泄漏证据。
	svc.BeginReplay()
	require.NoError(t, svc.Register(context.Background(), RegisterInput{Namespace: "public", ServiceName: "quiet-svc", IP: "10.0.0.9", Port: 8080, Weight: 1}))
	svc.EndReplay()
	require.Len(t, res(t, svc).Instances, 3, "svc unchanged; replayed register goes to quiet-svc")

	deadline := time.After(300 * time.Millisecond)
	for done := false; !done; {
		select {
		case ev := <-events:
			require.NotEqual(t, "quiet-svc", ev.ServiceName, "replay-phase event must be suppressed")
		case <-deadline:
			done = true
		}
	}

	q, err := svc.ListInstances("public", "quiet-svc", false)
	require.NoError(t, err)
	require.Len(t, q.Instances, 1)
}

func res(t *testing.T, svc *Service) ListResult {
	t.Helper()
	r, err := svc.ListInstances("public", "svc", false)
	require.NoError(t, err)
	return r
}
