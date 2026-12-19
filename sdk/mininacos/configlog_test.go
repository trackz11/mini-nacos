package mininacos

import (
	"bytes"
	"encoding/json"
	"log"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestConfigChangeLog_FormatDedupeAndCompare 拉取/推送共用状态：同内容不重复打印；
// 内容变化时输出 indent=4 的 JSON，合法 JSON 内容嵌套缩进，旧值未知为 null。
func TestConfigChangeLog_FormatDedupeAndCompare(t *testing.T) {
	var buf bytes.Buffer
	oldLogger := sdkLogger
	sdkLogger = log.New(&buf, "", 0)
	t.Cleanup(func() { sdkLogger = oldLogger })

	l := newConfigChangeLog()
	l.record("pull", "public", "DEFAULT_GROUP", "app.json", `{"replicas":1}`, "d1")
	// 同内容（如拉取后订阅立即推送同版本）不重复打印
	l.record("push", "public", "DEFAULT_GROUP", "app.json", `{"replicas":1}`, "d1")
	require.Equal(t, 1, strings.Count(buf.String(), `"source"`), "同内容不应重复打印")
	require.Contains(t, buf.String(), "\n    \"source\": \"pull\"")

	// 内容变化（推送）：输出 old/new 对比
	l.record("push", "public", "DEFAULT_GROUP", "app.json", `{"replicas":2}`, "d2")
	out := buf.String()
	require.Equal(t, 2, strings.Count(out, `"source"`))
	require.Contains(t, out, "\n    \"source\": \"push\"")
	require.Contains(t, out, "\n    \"oldDigest\": \"d1\"")
	require.Contains(t, out, "\n    \"newDigest\": \"d2\"")
	// 内容是合法 JSON 时嵌套输出：字段 4 空格、嵌套键 8 空格
	require.Contains(t, out, "\n    \"oldContent\": {\n        \"replicas\": 1\n    }")
	require.Contains(t, out, "\n    \"newContent\": {\n        \"replicas\": 2\n    }")

	dec := json.NewDecoder(strings.NewReader(out))
	var first, second map[string]any
	require.NoError(t, dec.Decode(&first))
	require.NoError(t, dec.Decode(&second))
	require.Equal(t, "pull", first["source"])
	require.Nil(t, first["oldContent"], "首次拉取此前无已知值时 oldContent 为 null")
	require.Equal(t, map[string]any{"replicas": float64(1)}, first["newContent"])
	require.Equal(t, "push", second["source"])
	require.Equal(t, map[string]any{"replicas": float64(1)}, second["oldContent"])
	require.Equal(t, map[string]any{"replicas": float64(2)}, second["newContent"])
}

// TestConfigChangeLog_NonJSONContentAndNilReceiver 非 JSON 内容按字符串输出；nil 接收者安全。
func TestConfigChangeLog_NonJSONContentAndNilReceiver(t *testing.T) {
	var buf bytes.Buffer
	oldLogger := sdkLogger
	sdkLogger = log.New(&buf, "", 0)
	t.Cleanup(func() { sdkLogger = oldLogger })

	var nilLog *configChangeLog
	nilLog.record("push", "public", "DEFAULT_GROUP", "app.yaml", "v1", "d1") // 不应 panic

	l := newConfigChangeLog()
	l.record("push", "public", "DEFAULT_GROUP", "app.yaml", "replicas: 3", "d1")
	out := buf.String()
	require.Contains(t, out, `"oldContent": null`)
	require.Contains(t, out, `"newContent": "replicas: 3"`)
	require.Contains(t, out, "\n    \"source\": \"push\"")
}
