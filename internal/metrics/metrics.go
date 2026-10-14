// Package metrics 实现 Prometheus 文本暴露格式（format version 0.0.4）的极简注册表：
// 计数器与 gauge 两种类型，零第三方依赖。输出按 family 名与 label 签名排序，
// 字节形态稳定，可直接做快照测试。
package metrics

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
)

const (
	typeCounter = "counter"
	typeGauge   = "gauge"
)

// Default 全局注册表；server/ws/bootstrap 直接向它打点（与业务包解耦，本包只依赖 stdlib）。
var Default = New()

type family struct {
	name   string
	help   string
	typ    string
	series map[string]float64 // label 签名 → 值
}

// Registry 指标注册表；并发安全。
type Registry struct {
	mu        sync.Mutex
	families  map[string]*family
	declared  map[string]bool
	declOrder []string
}

// New 空注册表。
func New() *Registry {
	return &Registry{
		families: map[string]*family{},
		declared: map[string]bool{},
	}
}

// Declare 登记指标元信息（类型与帮助文本）；幂等，仅首次生效。
// 未声明的指标在被使用时按 counter（无 label）自动创建，HELP 留空。
func (r *Registry) Declare(name, typ, help string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.declared[name] {
		return
	}
	r.declared[name] = true
	if typ != typeGauge {
		typ = typeCounter
	}
	if f := r.families[name]; f != nil {
		f.typ, f.help = typ, help // 已被使用过：补齐元信息
		return
	}
	r.declOrder = append(r.declOrder, name)
	r.families[name] = &family{name: name, help: help, typ: typ, series: map[string]float64{}}
}

// Add 计数器累加；labels 为 nil 表示无 label 序列。
func (r *Registry) Add(name string, delta float64, labels map[string]string) {
	sig := labelSig(labels)
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.families[name]
	if f == nil {
		f = &family{name: name, typ: typeCounter, series: map[string]float64{}}
		r.families[name] = f
	}
	f.series[sig] += delta
}

// Set 设置 gauge 当前值；labels 为 nil 表示无 label 序列。
func (r *Registry) Set(name string, v float64, labels map[string]string) {
	sig := labelSig(labels)
	r.mu.Lock()
	defer r.mu.Unlock()
	if f := r.families[name]; f != nil && f.typ == typeCounter {
		f.typ = typeGauge // 声明与使用冲突时以使用为准（gauge 语义更强）
	}
	f := r.families[name]
	if f == nil {
		f = &family{name: name, typ: typeGauge, series: map[string]float64{}}
		r.families[name] = f
	}
	f.series[sig] = v
}

// Handler 渲染 /metrics 文本暴露格式的处理器。
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(r.Render()))
	})
}

// Render 输出全部指标；family 名与序列签名均按字典序，保证稳定。
func (r *Registry) Render() string {
	r.mu.Lock()
	names := make([]string, 0, len(r.families))
	snapshot := map[string]*family{}
	for n, f := range r.families {
		names = append(names, n)
		cp := *f
		cp.series = make(map[string]float64, len(f.series))
		for k, v := range f.series {
			cp.series[k] = v
		}
		snapshot[n] = &cp
	}
	r.mu.Unlock()
	sort.Strings(names)

	var b strings.Builder
	for _, n := range names {
		f := snapshot[n]
		fmt.Fprintf(&b, "# HELP %s %s\n", f.name, f.help)
		fmt.Fprintf(&b, "# TYPE %s %s\n", f.name, f.typ)
		sigs := make([]string, 0, len(f.series))
		for sig := range f.series {
			sigs = append(sigs, sig)
		}
		sort.Strings(sigs)
		for _, sig := range sigs {
			name := f.name
			if sig != "" {
				name += "{" + sig + "}"
			}
			fmt.Fprintf(&b, "%s %s\n", name, formatValue(f.series[sig]))
		}
	}
	return b.String()
}

// labelSig 把 label 集合编译为 "k=\"v\",k2=\"v2\""（key 排序，值转义）。
func labelSig(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%q", k, labels[k]))
	}
	return strings.Join(parts, ",")
}

func formatValue(v float64) string {
	return strconv.FormatFloat(v, 'g', -1, 64)
}

func init() {
	// 项目内已知指标集中登记（HELP 文本即文档）；Declare 幂等。
	Default.Declare("mini_nacos_http_requests_total", typeCounter,
		"HTTP requests processed, by method/path/status code.")
	Default.Declare("mini_nacos_ws_connections", typeGauge,
		"Currently active WebSocket connections.")
	Default.Declare("mini_nacos_ws_frames_total", typeCounter,
		"WebSocket frames, by direction.")
	Default.Declare("mini_nacos_ws_slow_consumer_drops_total", typeCounter,
		"WebSocket connections dropped for slow consumption.")
	Default.Declare("mini_nacos_readindex_requests_total", typeCounter,
		"Business reads through the ReadIndex path, by result.")
	Default.Declare("mini_nacos_raft_term", typeGauge, "Current Raft term (cluster mode).")
	Default.Declare("mini_nacos_raft_commit_index", typeGauge, "Raft commit index (cluster mode).")
	Default.Declare("mini_nacos_raft_applied_index", typeGauge, "Raft last applied index (cluster mode).")
	Default.Declare("mini_nacos_naming_instances", typeGauge, "Registered instances.")
	Default.Declare("mini_nacos_config_total", typeGauge, "Stored configs.")
}
