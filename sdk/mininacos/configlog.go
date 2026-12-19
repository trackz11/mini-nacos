package mininacos

import (
	"bytes"
	"encoding/json"
	"strings"
	"sync"
)

// configChangeLog 记录每个配置坐标最近一次已知内容，用于只在内容真正变化时
// 输出 old/new 对比日志。拉取（pull）与推送（push）共用同一份状态：例如门面
// 先 HTTP 拉初值、随后订阅立即推同一版本时，只有 pull 会打印，不会重复。
type configChangeLog struct {
	mu    sync.Mutex
	known map[coordKey]configSnapshot
}

type configSnapshot struct {
	content string
	digest  string
}

// configChangeLogEntry 对比日志的 JSON 形状（字段顺序即输出顺序）。
// OldContent/NewContent 在内容本身是合法 JSON 时嵌入 JSON 节点（嵌套缩进便于
// 对比），否则按字符串输出；旧值未知时为 null。
type configChangeLogEntry struct {
	Source     string `json:"source"`
	Namespace  string `json:"namespace"`
	Group      string `json:"group"`
	DataID     string `json:"dataId"`
	OldDigest  string `json:"oldDigest"`
	NewDigest  string `json:"newDigest"`
	OldContent any    `json:"oldContent"`
	NewContent any    `json:"newContent"`
}

func newConfigChangeLog() *configChangeLog {
	return &configChangeLog{known: make(map[coordKey]configSnapshot)}
}

// record 在拉取或推送获得配置时调用：与同坐标最近一次已知内容相同则跳过；
// 否则输出 indent=4 的 JSON 对比日志并更新状态。source 为 "pull" 或 "push"。
func (l *configChangeLog) record(source, namespace, group, dataID, content, digest string) {
	if l == nil {
		return
	}
	key := coordKey{namespace, group, dataID}
	l.mu.Lock()
	old, seen := l.known[key]
	if seen && old.content == content {
		l.known[key] = configSnapshot{content: content, digest: digest}
		l.mu.Unlock()
		return
	}
	l.known[key] = configSnapshot{content: content, digest: digest}
	l.mu.Unlock()

	var oldContent any
	oldDigest := ""
	if seen {
		oldContent = jsonValueOrString(old.content)
		oldDigest = old.digest
	}
	entry := configChangeLogEntry{
		Source:     source,
		Namespace:  namespace,
		Group:      group,
		DataID:     dataID,
		OldDigest:  oldDigest,
		NewDigest:  digest,
		OldContent: oldContent,
		NewContent: jsonValueOrString(content),
	}
	pretty, err := marshalIndent4(entry)
	if err != nil {
		logf("config %s %s/%s/%s: marshal change log failed: %v", source, namespace, group, dataID, err)
		return
	}
	logf("%s", pretty)
}

// jsonValueOrString 内容为合法 JSON 时返回 RawMessage（由外层编码器按 indent=4
// 重新缩进，保留原始数字精度），否则作为普通字符串返回。
func jsonValueOrString(content string) any {
	if json.Valid([]byte(content)) {
		return json.RawMessage(content)
	}
	return content
}

// marshalIndent4 以 4 空格缩进序列化，且不转义 HTML 字符（配置里的 <、& 原样保留）。
func marshalIndent4(v any) (string, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", "    ")
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return "", err
	}
	return strings.TrimRight(buf.String(), "\n"), nil
}
