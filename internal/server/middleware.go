// HTTP 中间件：trace 注入、IP 限流、线性一致读标注、请求打点、JWT 认证、Leader 写转发、panic 兜底与访问日志。

package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/trackz11/mini-nacos/internal/authsvc"
	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/metrics"
	"github.com/trackz11/mini-nacos/internal/ratelimit"
	"github.com/trackz11/mini-nacos/internal/tracing"
)

// forwardedHeader 防转发回环的内部标记（design-m3 §5）
const forwardedHeader = "X-Mini-Nacos-Forwarded"

// ---------- 中间件：trace 与限流（M7 契约，design-m7 §2/§3） ----------

// traceMiddleware 最外层：入站头带合法 id 则沿用，否则生成；回写响应头并注入
// context（请求日志据此附 trace_id；转发中间件整包 Clone 头，跨节点自动透传）。
func traceMiddleware(next http.Handler, tr tracing.Tracer) http.Handler {
	if tr == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, ok := tracing.Sanitize(r.Header.Get(tr.Header()))
		if !ok {
			id = tr.NewID()
		}
		w.Header().Set(tr.Header(), id)
		next.ServeHTTP(w, r.WithContext(tracing.WithID(r.Context(), id)))
	})
}

// rateLimitMiddleware 按 remote IP 限流；/raft/* 与 /healthz 豁免——节点间 RPC
// 被限流会直接拖垮集群，探活必须恒可用。超限 429 + Retry-After。
func rateLimitMiddleware(next http.Handler, l ratelimit.Limiter) http.Handler {
	if l == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/raft/") || r.URL.Path == "/healthz" {
			next.ServeHTTP(w, r)
			return
		}
		key, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			key = r.RemoteAddr
		}
		if !l.Allow(key) {
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// ---------- 中间件：线性一致读（M4，design-m4 §4.2） ----------

// readHeader 读一致性级别标注：linearizable = 经 ReadIndex 确认，local = 本地读。
const readHeader = "X-Mini-Nacos-Read"

// linearizeMiddleware 业务 GET（/v1/ns/、/v1/cs/）先走 ReadIndex：Leader 记录
// commitIndex 并以一轮心跳确认领导权，等应用追平后再放行；非 Leader / 确认失败 /
// 等待超时退化为本地读。两条路径都以 readHeader 标注，客户端可感知一致性级别。
// Follower 不把读转发给 Leader（避免放大故障）——本地读是诚实降级而非错误。
func linearizeMiddleware(next http.Handler, reader consensus.LinearizableReader, logger *slog.Logger, m *metrics.Registry) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reader == nil || r.Method != http.MethodGet ||
			(!strings.HasPrefix(r.URL.Path, "/v1/ns/") && !strings.HasPrefix(r.URL.Path, "/v1/cs/")) {
			next.ServeHTTP(w, r)
			return
		}
		result := "local"
		if _, err := readConfirmed(r, reader); err == nil {
			result = "linearizable"
		} else {
			logger.Debug("linearizable read falls back to local",
				slog.String("path", r.URL.Path), slog.String("err", err.Error()))
		}
		if m != nil {
			m.Add("mini_nacos_readindex_requests_total", 1, map[string]string{"result": result})
		}
		w.Header().Set(readHeader, result)
		next.ServeHTTP(w, r)
	})
}

// readConfirmed ReadIndex 确认 + 等待应用追平；任一环节失败返回错误。
func readConfirmed(r *http.Request, reader consensus.LinearizableReader) (uint64, error) {
	idxCtx, idxCancel := context.WithTimeout(r.Context(), time.Second)
	defer idxCancel()
	idx, err := reader.ReadIndex(idxCtx)
	if err != nil {
		return 0, err
	}
	waitCtx, waitCancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer waitCancel()
	return idx, reader.WaitApplied(waitCtx, idx)
}

// requestMetrics 最外层请求计数，按 method/path/code 聚合（业务路径均为固定
// 路由串，无 label 基数问题）；/metrics 抓取自身不计入，避免噪声。
func requestMetrics(next http.Handler, m *metrics.Registry) http.Handler {
	if m == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		m.Add("mini_nacos_http_requests_total", 1, map[string]string{
			"method": r.Method, "path": r.URL.Path, "code": strconv.Itoa(rec.status),
		})
	})
}

// ---------- 中间件：认证（design-m3 §6.2） ----------

type identityCtxKey struct{}

// authMiddleware 解析并校验 JWT，按角色 × 动作 × namespace 授权。
func authMiddleware(next http.Handler, o *Options, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if o.Auth == nil {
			next.ServeHTTP(w, r)
			return
		}
		path := r.URL.Path
		// /metrics 与 healthz 同级放开（运维端点，生产部署由网络层保护）；
		// 控制台静态资源同样放开——页面不含数据，数据全部经下方鉴权 API 获取（design-m5 §3.2）
		if path == "/healthz" || path == "/metrics" || path == "/v1/auth/login" ||
			path == "/" || path == "/favicon.ico" || strings.HasPrefix(path, "/assets/") ||
			len(path) >= 6 && path[:6] == "/raft/" {
			next.ServeHTTP(w, r)
			return
		}
		// 用户表为空时放行首 admin 创建（handler 内强制校验一次性 bootstrap token，§6.3）
		if path == "/v1/auth/user" && r.Method == http.MethodPost && o.Auth.Count() == 0 {
			next.ServeHTTP(w, r)
			return
		}
		token := bearerToken(r)
		if token == "" && path == "/ws" { // WS 无法带自定义头，token 走查询参数
			token = r.URL.Query().Get("token")
		}
		if token == "" {
			writeError(w, http.StatusUnauthorized, "missing token")
			return
		}
		id, err := o.Auth.Authenticate(token)
		if err != nil {
			writeError(w, http.StatusUnauthorized, "invalid token: "+err.Error())
			return
		}

		// 动作与 namespace 判定
		action := authsvc.ActionRead
		switch {
		case len(path) >= 13 && path[:13] == "/v1/auth/user":
			action = authsvc.ActionAdmin
		case r.Method != http.MethodGet:
			action = authsvc.ActionWrite
		}
		ns := requestNamespace(r)
		if !o.Auth.Authorize(id, action, ns) {
			writeError(w, http.StatusForbidden, fmt.Sprintf("role %q is not allowed to %s namespace %q", id.Role, actionName(action), ns))
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), identityCtxKey{}, id)))
	})
}

func bearerToken(r *http.Request) string {
	h := r.Header.Get("Authorization")
	const prefix = "Bearer "
	if len(h) > len(prefix) && h[:len(prefix)] == prefix {
		return h[len(prefix):]
	}
	return ""
}

// requestNamespace 从 query 或 JSON body 提取 namespace（body 读取后回填，不破坏后续 handler）。
func requestNamespace(r *http.Request) string {
	ns := r.URL.Query().Get("namespace")
	if ns != "" {
		return ns
	}
	if r.Method != http.MethodGet && r.Body != nil {
		raw, err := io.ReadAll(io.LimitReader(r.Body, maxBodySize))
		if err == nil {
			r.Body = io.NopCloser(bytes.NewReader(raw)) // 回填
			var probe struct {
				Namespace string `json:"namespace"`
			}
			if json.Unmarshal(raw, &probe) == nil && probe.Namespace != "" {
				return probe.Namespace
			}
		}
	}
	return defaultNamespace
}

// IdentityFrom 取认证中间件注入的身份（handler 内需要 admin 校验时用）。
func IdentityFrom(ctx context.Context) (authsvc.Identity, bool) {
	id, ok := ctx.Value(identityCtxKey{}).(authsvc.Identity)
	return id, ok
}

func actionName(a authsvc.Action) string {
	switch a {
	case authsvc.ActionWrite:
		return "write"
	case authsvc.ActionAdmin:
		return "admin"
	default:
		return "read"
	}
}

// ---------- 中间件：写转发（design-m3 §5） ----------

var forwardClient = &http.Client{Timeout: 3 * time.Second}

func forwardMiddleware(next http.Handler, cluster ClusterInfo, nodeID string, logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// /raft/* 是节点间 RPC，绝不能当业务写请求转发（否则选举全乱）
		if cluster == nil || cluster.IsLeader() ||
			strings.HasPrefix(r.URL.Path, "/raft/") ||
			r.Header.Get(forwardedHeader) != "" || // 已转发到本节点，不再判断
			(r.Method != http.MethodPost && r.Method != http.MethodPut && r.Method != http.MethodDelete) {
			next.ServeHTTP(w, r)
			return
		}
		leader := cluster.LeaderAddr()
		if leader == "" {
			writeError(w, http.StatusServiceUnavailable, "no leader yet")
			return
		}
		var body io.Reader
		if r.Body != nil {
			body = r.Body
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+leader+r.URL.RequestURI(), body)
		if err != nil {
			writeError(w, http.StatusInternalServerError, "build forward request: "+err.Error())
			return
		}
		req.Header = r.Header.Clone()
		req.Header.Set(forwardedHeader, nodeID)
		resp, err := forwardClient.Do(req)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "forward to leader "+leader+": "+err.Error())
			return
		}
		defer resp.Body.Close()
		for k, vs := range resp.Header {
			for _, v := range vs {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	})
}

// statusRecorder 记录响应状态码；panic 兜底时据此判断是否还能补写 500。
type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

func (rec *statusRecorder) WriteHeader(code int) {
	rec.status, rec.wrote = code, true
	rec.ResponseWriter.WriteHeader(code)
}

func (rec *statusRecorder) Write(b []byte) (int, error) {
	rec.wrote = true
	return rec.ResponseWriter.Write(b)
}

// Hijack 显式转发：内嵌接口只提升其自身声明的方法，WebSocket 升级依赖此方法，
// 不转发则 gorilla Upgrade 的类型断言失败、握手返回 500。
func (rec *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := rec.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("response writer does not implement http.Hijacker")
	}
	return hj.Hijack()
}

// WithMiddleware 套上 recover 与请求日志中间件；auth 中间件 M3 插入。
func WithMiddleware(next http.Handler, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		defer func() {
			if p := recover(); p != nil {
				logger.Error("handler panicked", slog.Any("panic", p), slog.String("path", r.URL.Path))
				if !rec.wrote {
					writeError(rec, http.StatusInternalServerError, "internal error")
				}
			}
			logger.Info("http",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", rec.status),
				slog.Int64("dur_ms", time.Since(start).Milliseconds()),
				slog.String("remote", r.RemoteAddr),
				slog.String("trace_id", tracing.FromContext(r.Context())))
		}()
		next.ServeHTTP(rec, r)
	})
}
