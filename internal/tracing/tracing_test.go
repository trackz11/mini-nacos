package tracing

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDefault_HeaderName(t *testing.T) {
	require.Equal(t, "X-Trace-Id", Default().Header())
}

func TestDefault_ImplementsContract(t *testing.T) {
	var tr Tracer = Default() // 编译期确认实现契约
	require.Equal(t, "X-Trace-Id", tr.Header())
	require.Len(t, tr.NewID(), 32)
}

func TestDefault_NewID(t *testing.T) {
	tr := Default()
	seen := make(map[string]bool, 100)
	for i := 0; i < 100; i++ {
		id := tr.NewID()
		require.Regexp(t, `^[0-9a-f]{32}$`, id) // 16 字节 → 32 字符小写 hex
		seen[id] = true
	}
	require.Len(t, seen, 100) // 100 次全不重复（128 位随机，碰撞概率可忽略）
}

func TestSanitize(t *testing.T) {
	// 合法：非空、可打印 ASCII、长度 ≤64（边界 64 原样放行）
	id := strings.Repeat("a", 64)
	got, ok := Sanitize(id)
	require.True(t, ok)
	require.Equal(t, id, got)

	got, ok = Sanitize("abc-ABC_123.~")
	require.True(t, ok)
	require.Equal(t, "abc-ABC_123.~", got)

	// 空
	_, ok = Sanitize("")
	require.False(t, ok)

	// 超长（65 > 64）
	_, ok = Sanitize(strings.Repeat("a", 65))
	require.False(t, ok)

	// 控制字符（含结尾换行这种典型日志注入）
	_, ok = Sanitize("abc\n")
	require.False(t, ok)
	_, ok = Sanitize("ab\x01c")
	require.False(t, ok)

	// 非 ASCII
	_, ok = Sanitize("trace中文")
	require.False(t, ok)

	// 空格（0x20）在白名单 0x21~0x7E 之外
	_, ok = Sanitize("a b")
	require.False(t, ok)
}

func TestContextRoundTrip(t *testing.T) {
	ctx := context.Background()
	require.Equal(t, "", FromContext(ctx)) // 无 id → 空串

	ctx = WithID(ctx, "trace-1")
	require.Equal(t, "trace-1", FromContext(ctx))
}
