package mininacos

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/sdk/session"
)

func TestPicker_WeightedRR(t *testing.T) {
	a := session.Instance{IP: "10.0.0.1", Port: 8001, Weight: 2, Healthy: true}
	b := session.Instance{IP: "10.0.0.2", Port: 8002, Weight: 1, Healthy: true}

	p := newPicker(PickerRoundRobin)
	_, ok := p.Pick()
	require.False(t, ok, "空列表应返回不可用")

	p.replace([]session.Instance{a, b})

	countA, countB := 0, 0
	for i := 0; i < 300; i++ {
		inst, ok := p.Pick()
		require.True(t, ok)
		switch inst.IP {
		case a.IP:
			countA++
		case b.IP:
			countB++
		}
	}
	// 期望 200:100（平滑 WRR 对 2:1 精确轮转），容差 ±15%
	require.InDelta(t, 200, countA, 30, "权重 2 实例分布应≈2/3")
	require.InDelta(t, 100, countB, 15, "权重 1 实例分布应≈1/3")
	require.Equal(t, 300, countA+countB)

	// ReportFailure：实例 10s 内不参与 Pick
	p.ReportFailure(a)
	for i := 0; i < 50; i++ {
		inst, ok := p.Pick()
		require.True(t, ok)
		require.NotEqual(t, a.IP, inst.IP, "失败实例应被摘除")
	}

	// 全部摘除后无可用实例
	p.ReportFailure(b)
	_, ok = p.Pick()
	require.False(t, ok)
}

func TestPicker_SkipUnhealthyAndZeroWeight(t *testing.T) {
	bad := session.Instance{IP: "10.0.0.9", Port: 8009, Weight: 0, Healthy: true}
	sick := session.Instance{IP: "10.0.0.8", Port: 8008, Weight: 5, Healthy: false}
	good := session.Instance{IP: "10.0.0.7", Port: 8007, Weight: 1, Healthy: true}

	p := newPicker(PickerRandom)
	p.replace([]session.Instance{bad, sick, good})
	for i := 0; i < 30; i++ {
		inst, ok := p.Pick()
		require.True(t, ok)
		require.Equal(t, good.IP, inst.IP, "weight<=0 与不健康实例不参与")
	}
}
