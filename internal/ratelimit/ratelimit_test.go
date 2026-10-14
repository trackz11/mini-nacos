package ratelimit

import (
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// clockNS 可调时钟（纳秒）：TestMain 把 nowFn 换成读它的实现，测试用 setNowNS
// 精确驱动令牌桶数学。并发阶段先 Store 再起 goroutine、Wait 后再 Store，读写不交叠，
// -race 干净。
var clockNS atomic.Int64

// setNowNS 把当前时钟设为 ns 纳秒（自 Unix 纪元）。
func setNowNS(ns int64) { clockNS.Store(ns) }

func TestMain(m *testing.M) {
	setNowNS(0)
	nowFn = func() time.Time { return time.Unix(0, clockNS.Load()) }
	os.Exit(m.Run())
}

func TestNoop(t *testing.T) {
	l := Noop()
	for i := 0; i < 1000; i++ {
		require.True(t, l.Allow("any"), "Noop 必须恒放行")
	}
}

func TestGlobal_BurstThenReject(t *testing.T) {
	setNowNS(0)
	l := Global(10, 3) // 时钟冻结：无补充
	for i := 0; i < 3; i++ {
		require.True(t, l.Allow("g"), "初始 burst 内第 %d 个应放行", i+1)
	}
	for i := 0; i < 5; i++ {
		require.False(t, l.Allow("g"), "burst 耗尽后应拒绝")
	}
}

func TestGlobal_RefillOverTime(t *testing.T) {
	setNowNS(0)
	l := Global(10, 2) // 1/rps = 0.1s = 1e8 ns → 一个令牌
	require.True(t, l.Allow("g"))
	require.True(t, l.Allow("g"))
	require.False(t, l.Allow("g"))

	// 前进 1/rps × 2 秒 → 恰好补 2 个（2e8×10/1e9 = 2.0，浮点精确）
	setNowNS(2 * 1e8)
	require.True(t, l.Allow("g"))
	require.True(t, l.Allow("g"))
	require.False(t, l.Allow("g"))

	// 分数速率：rps=2.5，前进 0.4s（= 1/rps）恰好补 1 个（4e8×2.5/1e9 = 1.0）
	setNowNS(0)
	l2 := Global(2.5, 1)
	require.True(t, l2.Allow("g"))
	require.False(t, l2.Allow("g"))
	setNowNS(4 * 1e8)
	require.True(t, l2.Allow("g"))
	require.False(t, l2.Allow("g"))
}

func TestGlobal_RefillCapAtBurst(t *testing.T) {
	setNowNS(0)
	l := Global(10, 5)
	for i := 0; i < 5; i++ {
		require.True(t, l.Allow("g"))
	}
	require.False(t, l.Allow("g"))

	setNowNS(100 * 1e9) // 前进 100s → 名义补充 1000 个，必须封顶 burst=5
	for i := 0; i < 5; i++ {
		require.True(t, l.Allow("g"), "封顶后仍应只有 burst 个可放行")
	}
	require.False(t, l.Allow("g"))
}

func TestGlobal_NormalizeParams(t *testing.T) {
	// rps<=0 → Noop 语义（0 = 关闭限流）
	require.True(t, Global(0, 10).Allow("g"))
	require.True(t, Global(0, 10).Allow("g"))
	require.True(t, Global(-1, 10).Allow("g"))

	// burst<1 → 规范为 1
	setNowNS(0)
	l := Global(10, 0)
	require.True(t, l.Allow("g"))
	require.False(t, l.Allow("g"))
}

func TestGlobal_Concurrent(t *testing.T) {
	setNowNS(0)
	const burst = 10
	l := Global(10, burst)

	const goroutines, perG = 50, 100
	var (
		wg      sync.WaitGroup
		start   = make(chan struct{})
		allowed atomic.Int64
	)
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < perG; i++ {
				if l.Allow("g") {
					allowed.Add(1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	// 时钟冻结、无补充：50×100 次尝试下总放行数 == 理论值 burst
	require.Equal(t, int64(burst), allowed.Load())

	// 时间前进 1/rps × 3 秒 → 恰好补 3 个，理论值 = burst + 补充
	setNowNS(3 * 1e8)
	for i := 0; i < 100; i++ {
		if l.Allow("g") {
			allowed.Add(1)
		}
	}
	require.Equal(t, int64(burst+3), allowed.Load())
}

func TestPerIP_KeyIsolation(t *testing.T) {
	setNowNS(0)
	l := PerIP(10, 1)
	require.True(t, l.Allow("1.1.1.1"))
	require.False(t, l.Allow("1.1.1.1")) // key a 打爆
	require.True(t, l.Allow("2.2.2.2"))  // 不影响 key b
	require.True(t, l.Allow("3.3.3.3"))
	require.False(t, l.Allow("2.2.2.2"))

	// 时间前进后各 key 独立补充（各补 1 个）
	setNowNS(1e8)
	require.True(t, l.Allow("1.1.1.1"))
	require.True(t, l.Allow("2.2.2.2"))
	require.True(t, l.Allow("3.3.3.3"))
}

func TestPerIP_NormalizeParams(t *testing.T) {
	// rps<=0 → Noop 语义
	require.True(t, PerIP(0, 5).Allow("x"))
	require.True(t, PerIP(0, 5).Allow("x"))
	require.True(t, PerIP(-1, 5).Allow("x"))

	// burst<1 → 规范为 1
	setNowNS(0)
	l := PerIP(10, 0)
	require.True(t, l.Allow("x"))
	require.False(t, l.Allow("x"))
}

func TestPerIP_GC(t *testing.T) {
	setNowNS(0)
	p := &perIP{rps: 10, burst: 1, buckets: map[string]*ipBucket{}}
	stale := time.Unix(0, 0).Add(-11 * time.Minute) // 比 idleAfter（10min）更老
	for i := 0; i < maxKeys; i++ {
		p.buckets["stale-"+strconv.Itoa(i)] = &ipBucket{
			tokenBucket: &tokenBucket{rps: 10, burst: 1, tokens: 1, last: stale},
			lastSeen:    stale,
		}
	}
	require.Len(t, p.buckets, maxKeys)

	// 第 maxKeys+1 个 key 进入 → 超过 maxKeys 触发顺手清理：过期 key 全清、活跃 key 保留
	require.True(t, p.Allow("active"))
	require.Len(t, p.buckets, 1)
	require.Contains(t, p.buckets, "active")
}
