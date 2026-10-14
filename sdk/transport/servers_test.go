package transport

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestServers_RotateRing(t *testing.T) {
	s := NewServers("a", "b", "c")
	require.Equal(t, 3, s.Len())
	require.Equal(t, "a", s.Current())
	require.Equal(t, "b", s.Rotate())
	require.Equal(t, "b", s.Current())
	require.Equal(t, "c", s.Rotate())
	require.Equal(t, "a", s.Rotate()) // 环形绕回首地址
}

func TestServers_FilterEmpty(t *testing.T) {
	s := NewServers("a", "", "b", "  ")
	require.Equal(t, 2, s.Len(), "空串与纯空白地址应被过滤")
	require.Equal(t, "a", s.Current())
	require.Equal(t, "b", s.Rotate())
}

func TestServers_KeepPrimary(t *testing.T) {
	s := NewServers("only")
	require.Equal(t, 1, s.Len())
	require.Equal(t, "only", s.Rotate(), "单地址环形 Rotate 仍是自身")
}
