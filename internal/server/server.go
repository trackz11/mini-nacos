// Package server 承载 REST 路由、中间件、handler 与 DTO。
// 中间件链（design-m3 §5/§6）：recover → requestLog → auth（--auth 时）→
// forward（集群模式写请求代理到 Leader）→ handler。
package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/zelinw/mini-nacos/internal/authsvc"
	"github.com/zelinw/mini-nacos/internal/configsvc"
	"github.com/zelinw/mini-nacos/internal/consensus"
	"github.com/zelinw/mini-nacos/internal/metrics"
	"github.com/zelinw/mini-nacos/internal/naming"
	"github.com/zelinw/mini-nacos/internal/nssvc"
	"github.com/zelinw/mini-nacos/internal/ratelimit"
	"github.com/zelinw/mini-nacos/internal/tracing"
)

// maxBodySize 单请求体上限 64KB（§8）。
const maxBodySize = 64<<10 + 256<<10 // 注册小请求与 256KB 配置内容共用通道

const (
	defaultNamespace = "public"
	defaultGroup     = "DEFAULT_GROUP"
	// forwardedHeader 防转发回环的内部标记（design-m3 §5）
	forwardedHeader = "X-Mini-Nacos-Forwarded"
)

var (
	namespaceRe   = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	serviceNameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)
	groupRe       = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	dataIDRe      = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,256}$`)
)

// ClusterInfo 集群视角（raft.Node 或 bootstrap 的单机适配器实现）。
type ClusterInfo interface {
	IsLeader() bool
	LeaderAddr() string  // "" = 选举中，无 Leader
	StatusSnapshot() any // /v1/operator/status 响应体
}

// SubscriptionsViewer 订阅关系查询能力（ws.Gateway 实现，design-m5 §2.1）。
type SubscriptionsViewer interface {
	SubscriptionsSnapshot() any
}

// Options 装配参数；nil 字段按能力缺失处理（不挂路由/不启用中间件）。
type Options struct {
	Naming        *naming.Service
	Config        *configsvc.Service
	Auth          *authsvc.Service // nil = 鉴权关闭（--auth off）
	NS            *nssvc.Service   // nil = 不挂命名空间管理路由（M5）
	NodeID        string
	WSHandler     http.Handler                 // /ws
	RaftHandler   http.Handler                 // /raft/*（绕过业务鉴权：节点间信任由部署网络保障）
	Cluster       ClusterInfo                  // nil = 单机模式（不转发）
	Subscriptions SubscriptionsViewer          // nil = 不挂 /v1/operator/subscriptions
	ConsoleFS     fs.FS                        // 控制台静态资源；nil = 不挂 /（embed 自 frontend/dist）
	Reader        consensus.LinearizableReader // nil = 业务读不做 ReadIndex（纯本地读）
	Metrics       *metrics.Registry            // nil = 不挂 /metrics、不打点
	Tracer        tracing.Tracer               // nil = 不注入 trace 头/上下文（M7 契约）
	Limiter       ratelimit.Limiter            // nil = 不限流（M7 契约）
	Logger        *slog.Logger
}

// New 组装全部路由并套上完整中间件链，返回最终 http.Handler。
func New(o Options) http.Handler {
	logger := o.Logger
	if logger == nil {
		logger = slog.Default()
	}
	api := &API{svc: o.Naming, log: logger}
	cs := &csAPI{svc: o.Config}
	au := &authAPI{svc: o.Auth}
	op := &opAPI{cluster: o.Cluster, nodeID: o.NodeID, subs: o.Subscriptions}
	nsa := &nsAPI{ns: o.NS, configs: o.Config, naming: o.Naming, auth: o.Auth}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/ns/instance", api.handleRegister)
	mux.HandleFunc("DELETE /v1/ns/instance", api.handleDeregister)
	mux.HandleFunc("PUT /v1/ns/beat", api.handleBeat)
	mux.HandleFunc("GET /v1/ns/instance/list", api.handleInstanceList)
	mux.HandleFunc("PUT /v1/ns/instance/weight", api.handleWeightUpdate)
	mux.HandleFunc("GET /v1/ns/service/list", api.handleServiceList)
	mux.HandleFunc("PUT /v1/ns/service", api.handleServiceUpdate)
	mux.HandleFunc("GET /v1/ns/service", api.handleServiceGet)
	mux.HandleFunc("POST /v1/cs/config", cs.handlePublish)
	mux.HandleFunc("GET /v1/cs/config", cs.handleGet)
	mux.HandleFunc("DELETE /v1/cs/config", cs.handleDelete)
	mux.HandleFunc("GET /v1/cs/config/list", cs.handleList)
	mux.HandleFunc("GET /v1/cs/config/history", cs.handleHistory)
	mux.HandleFunc("POST /v1/cs/config/rollback", cs.handleRollback)
	mux.HandleFunc("GET /v1/cs/config/export", cs.handleExport)
	mux.HandleFunc("POST /v1/cs/config/import", cs.handleImport)
	mux.HandleFunc("POST /v1/cs/config/beta", cs.handleBetaPublish)
	mux.HandleFunc("POST /v1/cs/config/beta/release", cs.handleBetaRelease)
	mux.HandleFunc("POST /v1/cs/config/beta/abandon", cs.handleBetaAbandon)
	mux.HandleFunc("POST /v1/auth/login", au.handleLogin)
	mux.HandleFunc("POST /v1/auth/token/revoke", au.handleTokenRevoke)
	mux.HandleFunc("POST /v1/auth/user", au.handleUserUpsert)
	mux.HandleFunc("DELETE /v1/auth/user", au.handleUserDelete)
	mux.HandleFunc("GET /v1/auth/user/list", au.handleUserList)
	if o.NS != nil {
		mux.HandleFunc("POST /v1/namespace", nsa.handleCreate)
		mux.HandleFunc("DELETE /v1/namespace", nsa.handleDelete)
		mux.HandleFunc("GET /v1/namespace/list", nsa.handleList)
	}
	mux.HandleFunc("GET /v1/operator/status", op.handleStatus)
	if o.Subscriptions != nil {
		mux.HandleFunc("GET /v1/operator/subscriptions", op.handleSubscriptions)
	}
	mux.Handle("GET /healthz", NewHealthzHandler(o.NodeID))
	if o.Metrics != nil {
		mux.Handle("GET /metrics", o.Metrics.Handler())
	}
	if o.WSHandler != nil {
		mux.Handle("GET /ws", o.WSHandler)
	}
	if o.RaftHandler != nil {
		mux.Handle("/raft/", o.RaftHandler)
	}
	if o.ConsoleFS != nil {
		// 不带方法注册：与 "/raft/"（同样不带方法）仅是路径包含关系，无模式冲突；
		// 业务路由均更具体，优先命中
		mux.Handle("/", consoleHandler(o.ConsoleFS))
	}

	var h http.Handler = mux
	h = linearizeMiddleware(h, o.Reader, logger, o.Metrics)
	h = forwardMiddleware(h, o.Cluster, o.NodeID, logger)
	h = authMiddleware(h, &o, logger)
	h = WithMiddleware(h, logger)
	h = requestMetrics(h, o.Metrics)
	h = rateLimitMiddleware(h, o.Limiter)
	h = traceMiddleware(h, o.Tracer)
	return h
}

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

// ---------- naming DTO 与 handler（M1/M2 语义不变） ----------

type API struct {
	svc *naming.Service
	log *slog.Logger
}

type instanceRequest struct {
	Namespace   string            `json:"namespace"`
	ServiceName string            `json:"serviceName"`
	IP          string            `json:"ip"`
	Port        int               `json:"port"`
	Weight      float64           `json:"weight"`
	Metadata    map[string]string `json:"metadata"`
	Persistent  bool              `json:"persistent"` // M6：持久实例（服务端探测保活）
	Probe       string            `json:"probe"`      // 持久实例探测方式：tcp（缺省）| http
}

type okResponse struct {
	OK bool `json:"ok"`
}

type instanceJSON struct {
	IP           string            `json:"ip"`
	Port         int               `json:"port"`
	Weight       float64           `json:"weight"`
	Healthy      bool              `json:"healthy"`
	Metadata     map[string]string `json:"metadata"`
	RegisteredAt time.Time         `json:"registeredAt"`
	Persistent   bool              `json:"persistent"`
	Probe        string            `json:"probe,omitempty"`
}

type instanceListResponse struct {
	Namespace    string         `json:"namespace"`
	Service      string         `json:"service"`
	Count        int            `json:"count"`
	HealthyCount int            `json:"healthyCount"`
	Instances    []instanceJSON `json:"instances"`
}

type serviceListResponse struct {
	Count    int      `json:"count"`
	Services []string `json:"services"`
}

type errorResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// healthzResponse 字段顺序固定，保证响应字节形态稳定可测。
type healthzResponse struct {
	Status string `json:"status"`
	Node   string `json:"node"`
}

// NewHealthzHandler 返回存活探针处理器，响应 {"status":"UP","node":<nodeID>}。
func NewHealthzHandler(nodeID string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(healthzResponse{Status: "UP", Node: nodeID})
	})
}

func (a *API) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req instanceRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := validateInstance(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Weight <= 0 {
		req.Weight = 1.0 // 权重缺省
	}
	if req.Weight > 1000 {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid weight %v: must be in (0,1000]", req.Weight))
		return
	}
	err := a.svc.Register(r.Context(), naming.RegisterInput{
		Namespace:   req.Namespace,
		ServiceName: req.ServiceName,
		IP:          req.IP,
		Port:        req.Port,
		Weight:      req.Weight,
		Metadata:    req.Metadata,
		Persistent:  req.Persistent,
		Probe:       req.Probe,
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (a *API) handleDeregister(w http.ResponseWriter, r *http.Request) {
	var req instanceRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := validateInstance(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	key := naming.InstanceKey{Namespace: req.Namespace, ServiceName: req.ServiceName, IP: req.IP, Port: req.Port}
	if err := a.svc.Deregister(r.Context(), key); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (a *API) handleBeat(w http.ResponseWriter, r *http.Request) {
	var req instanceRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := validateInstance(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	key := naming.InstanceKey{Namespace: req.Namespace, ServiceName: req.ServiceName, IP: req.IP, Port: req.Port}
	// 404 是给 SDK 的重注册信号（§7.5）
	if err := a.svc.Beat(key); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (a *API) handleInstanceList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	svcName := q.Get("serviceName")
	if !serviceNameRe.MatchString(svcName) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid or missing serviceName %q", svcName))
		return
	}
	ns := q.Get("namespace")
	if ns == "" {
		ns = defaultNamespace
	}
	if !namespaceRe.MatchString(ns) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q", ns))
		return
	}
	healthyOnly := q.Get("healthyOnly") == "true" || q.Get("healthyOnly") == "1"

	res, err := a.svc.ListInstances(ns, svcName, healthyOnly)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	resp := instanceListResponse{
		Namespace:    res.Namespace,
		Service:      res.ServiceName,
		Count:        res.Count,
		HealthyCount: res.HealthyCount,
		Instances:    make([]instanceJSON, 0, len(res.Instances)),
	}
	for _, inst := range res.Instances {
		resp.Instances = append(resp.Instances, instanceJSON{
			IP: inst.IP, Port: inst.Port, Weight: inst.Weight,
			Healthy: inst.Healthy, Metadata: inst.Metadata, RegisteredAt: inst.RegisteredAt,
			Persistent: inst.Persistent, Probe: inst.Probe,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *API) handleServiceList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ns := q.Get("namespace")
	if ns == "" {
		ns = defaultNamespace
	}
	if !namespaceRe.MatchString(ns) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q", ns))
		return
	}
	page, err := strconv.Atoi(q.Get("page"))
	if err != nil || page < 1 {
		page = 1
	}
	pageSize, err := strconv.Atoi(q.Get("pageSize"))
	if err != nil || pageSize < 1 {
		pageSize = 100
	}
	if pageSize > 500 {
		writeError(w, http.StatusBadRequest, "invalid pageSize: must be in 1-500")
		return
	}
	names, total := a.svc.ListServices(ns, (page-1)*pageSize, pageSize)
	writeJSON(w, http.StatusOK, serviceListResponse{Count: total, Services: names})
}

// ---------- 服务级元数据与权重热调（M6，design-m6 §1.3） ----------

type serviceUpdateRequest struct {
	Namespace        string            `json:"namespace"`
	ServiceName      string            `json:"serviceName"`
	ProtectThreshold *float64          `json:"protectThreshold"` // nil = 保留现值
	Metadata         map[string]string `json:"metadata"`         // nil = 保留现值
}

type serviceInfoResponse struct {
	Namespace        string            `json:"namespace"`
	ServiceName      string            `json:"serviceName"`
	ProtectThreshold float64           `json:"protectThreshold"`
	Metadata         map[string]string `json:"metadata"`
	Count            int               `json:"count"`
	HealthyCount     int               `json:"healthyCount"`
	PersistentCount  int               `json:"persistentCount"`
}

// handleServiceUpdate 更新服务级信息（protectThreshold 防雪崩 / 服务元数据）；
// 缺省字段保留现值，整体作为一次 UpdateService 命令提交（upsert 幂等）。
func (a *API) handleServiceUpdate(w http.ResponseWriter, r *http.Request) {
	var req serviceUpdateRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if !namespaceRe.MatchString(req.Namespace) {
		req.Namespace = defaultNamespace
	}
	if !serviceNameRe.MatchString(req.ServiceName) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid or missing serviceName %q", req.ServiceName))
		return
	}
	info, _ := a.svc.ServiceInfo(req.Namespace, req.ServiceName) // 无记录按零值起步
	info.Namespace, info.ServiceName = req.Namespace, req.ServiceName
	if req.ProtectThreshold != nil {
		if *req.ProtectThreshold < 0 || *req.ProtectThreshold > 1 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid protectThreshold %v: must be in [0,1]", *req.ProtectThreshold))
			return
		}
		info.ProtectThreshold = *req.ProtectThreshold
	}
	if req.Metadata != nil {
		info.Metadata = req.Metadata
	}
	if err := a.svc.UpdateService(r.Context(), info); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

// handleServiceGet 服务信息 + 实例计数；服务无实例且无记录 → 404。
func (a *API) handleServiceGet(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ns := q.Get("namespace")
	if ns == "" {
		ns = defaultNamespace
	}
	svcName := q.Get("serviceName")
	if !namespaceRe.MatchString(ns) || !serviceNameRe.MatchString(svcName) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q or serviceName %q", ns, svcName))
		return
	}
	info, ok := a.svc.ServiceInfo(ns, svcName)
	res, err := a.svc.ListInstances(ns, svcName, false)
	if !ok && err != nil {
		writeAPIError(w, err) // 双双未知 → 404
		return
	}
	resp := serviceInfoResponse{
		Namespace: ns, ServiceName: svcName,
		ProtectThreshold: info.ProtectThreshold, Metadata: info.Metadata,
		Count: res.Count, HealthyCount: res.HealthyCount,
	}
	for _, inst := range res.Instances {
		if inst.Persistent {
			resp.PersistentCount++
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

// handleWeightUpdate 权重热调：不重注册直接改权重，变更经事件推送订阅端。
func (a *API) handleWeightUpdate(w http.ResponseWriter, r *http.Request) {
	var req instanceRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if err := validateInstance(&req); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Weight <= 0 || req.Weight > 1000 {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid weight %v: must be in (0,1000]", req.Weight))
		return
	}
	key := naming.InstanceKey{Namespace: req.Namespace, ServiceName: req.ServiceName, IP: req.IP, Port: req.Port}
	if err := a.svc.UpdateWeight(r.Context(), key, req.Weight); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

// ---------- config handler（M2 + M3 灰度） ----------

type csAPI struct {
	svc *configsvc.Service
}

type configPublishRequest struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	DataID    string `json:"dataId"`
	Content   string `json:"content"`
	Format    string `json:"format"`
}

type betaPublishRequest struct {
	Namespace string   `json:"namespace"`
	Group     string   `json:"group"`
	DataID    string   `json:"dataId"`
	Content   string   `json:"content"`
	IPs       []string `json:"ips"`
}

type configListItem struct {
	Namespace string    `json:"namespace"`
	Group     string    `json:"group"`
	DataID    string    `json:"dataId"`
	Digest    string    `json:"digest"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type configListResponse struct {
	Count int              `json:"count"`
	Items []configListItem `json:"items"`
}

func (cs *csAPI) handlePublish(w http.ResponseWriter, r *http.Request) {
	var req configPublishRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	key, err := cs.validateKey(w, req.Namespace, req.Group, req.DataID)
	if err != nil {
		return
	}
	if len(req.Content) > 256<<10 {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("content too large: %d bytes (max %d)", len(req.Content), 256<<10))
		return
	}
	if req.Format == "" {
		req.Format = "text"
	}
	switch req.Format {
	case "text", "yaml", "json", "properties":
	default:
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid format %q: must be text|yaml|json|properties", req.Format))
		return
	}
	err = cs.svc.Publish(r.Context(), configsvc.PublishInput{
		Namespace: key.Namespace, Group: key.Group, DataID: key.DataID,
		Content: req.Content, Format: req.Format,
	})
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (cs *csAPI) handleGet(w http.ResponseWriter, r *http.Request) {
	key, ok := cs.parseKey(w, r)
	if !ok {
		return
	}
	cfg, err := cs.svc.Get(key.Namespace, key.Group, key.DataID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, cfg)
}

func (cs *csAPI) handleDelete(w http.ResponseWriter, r *http.Request) {
	key, ok := cs.parseKey(w, r)
	if !ok {
		return
	}
	if err := cs.svc.Delete(r.Context(), key); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (cs *csAPI) handleList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	ns := q.Get("namespace")
	if ns == "" {
		ns = defaultNamespace
	}
	if !namespaceRe.MatchString(ns) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q", ns))
		return
	}
	page, err := strconv.Atoi(q.Get("page"))
	if err != nil || page < 1 {
		page = 1
	}
	pageSize, err := strconv.Atoi(q.Get("pageSize"))
	if err != nil || pageSize < 1 {
		pageSize = 100
	}
	if pageSize > 500 {
		writeError(w, http.StatusBadRequest, "invalid pageSize: must be in 1-500")
		return
	}
	keys, total := cs.svc.List(ns, (page-1)*pageSize, pageSize)
	items := make([]configListItem, 0, len(keys))
	for _, k := range keys {
		cfg, err := cs.svc.Get(k.Namespace, k.Group, k.DataID)
		if err != nil {
			continue // 并发删除的项跳过
		}
		items = append(items, configListItem{
			Namespace: k.Namespace, Group: k.Group, DataID: k.DataID,
			Digest: cfg.Digest, UpdatedAt: cfg.UpdatedAt,
		})
	}
	writeJSON(w, http.StatusOK, configListResponse{Count: total, Items: items})
}

func (cs *csAPI) handleBetaPublish(w http.ResponseWriter, r *http.Request) {
	var req betaPublishRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	key, err := cs.validateKey(w, req.Namespace, req.Group, req.DataID)
	if err != nil {
		return
	}
	if len(req.Content) > 256<<10 {
		writeError(w, http.StatusBadRequest, "content too large")
		return
	}
	if len(req.IPs) == 0 {
		writeError(w, http.StatusBadRequest, "ips (whitelist) is required for beta")
		return
	}
	if err := cs.svc.PublishBeta(r.Context(), key, req.Content, req.IPs); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (cs *csAPI) handleBetaRelease(w http.ResponseWriter, r *http.Request) {
	key, ok := cs.parseKey(w, r)
	if !ok {
		return
	}
	if err := cs.svc.BetaRelease(r.Context(), key); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (cs *csAPI) handleBetaAbandon(w http.ResponseWriter, r *http.Request) {
	key, ok := cs.parseKey(w, r)
	if !ok {
		return
	}
	if err := cs.svc.BetaAbandon(r.Context(), key); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

// ---------- 配置历史与回滚（M4，design-m4 §1） ----------

type historyItem struct {
	Version   uint64    `json:"version"`
	Type      string    `json:"type"`
	Digest    string    `json:"digest"`
	Format    string    `json:"format"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type historyResponse struct {
	Count int           `json:"count"`
	Items []historyItem `json:"items"`
}

// handleHistory 返回变更历史（新→旧）；无历史且配置不存在 → 404。
func (cs *csAPI) handleHistory(w http.ResponseWriter, r *http.Request) {
	key, ok := cs.parseKey(w, r)
	if !ok {
		return
	}
	entries, err := cs.svc.History(key.Namespace, key.Group, key.DataID)
	if err != nil {
		writeAPIError(w, err)
		return
	}
	resp := historyResponse{Count: len(entries), Items: make([]historyItem, 0, len(entries))}
	for _, e := range entries {
		resp.Items = append(resp.Items, historyItem{
			Version: e.Version, Type: e.Type, Digest: e.Digest,
			Format: e.Format, UpdatedAt: e.UpdatedAt,
		})
	}
	writeJSON(w, http.StatusOK, resp)
}

type rollbackRequest struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	DataID    string `json:"dataId"`
	Version   uint64 `json:"version"`
}

// handleRollback 回滚到指定历史版本（内部实现为一次普通发布旧内容）。
func (cs *csAPI) handleRollback(w http.ResponseWriter, r *http.Request) {
	var req rollbackRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Version == 0 {
		writeError(w, http.StatusBadRequest, "version is required (see config history)")
		return
	}
	key, err := cs.validateKey(w, req.Namespace, req.Group, req.DataID)
	if err != nil {
		return
	}
	if err := cs.svc.Rollback(r.Context(), key, req.Version); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

// validateKey 校验并补默认值，失败时已写响应。
func (cs *csAPI) validateKey(w http.ResponseWriter, ns, group, dataID string) (configsvc.Key, error) {
	if ns == "" {
		ns = defaultNamespace
	}
	if group == "" {
		group = defaultGroup
	}
	if !namespaceRe.MatchString(ns) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q", ns))
		return configsvc.Key{}, errHandled
	}
	if !groupRe.MatchString(group) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid group %q", group))
		return configsvc.Key{}, errHandled
	}
	if !dataIDRe.MatchString(dataID) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid dataId %q", dataID))
		return configsvc.Key{}, errHandled
	}
	return configsvc.Key{Namespace: ns, Group: group, DataID: dataID}, nil
}

// errHandled 哨兵：validateKey 已写响应，调用方直接 return。
var errHandled = errors.New("handled")

// parseKey 解析并校验 GET/DELETE 的 query 参数。
func (cs *csAPI) parseKey(w http.ResponseWriter, r *http.Request) (configsvc.Key, bool) {
	q := r.URL.Query()
	ns := q.Get("namespace")
	if ns == "" {
		ns = defaultNamespace
	}
	group := q.Get("group")
	if group == "" {
		group = defaultGroup
	}
	dataID := q.Get("dataId")
	if !namespaceRe.MatchString(ns) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q", ns))
		return configsvc.Key{}, false
	}
	if !groupRe.MatchString(group) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid group %q", group))
		return configsvc.Key{}, false
	}
	if !dataIDRe.MatchString(dataID) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid or missing dataId %q", dataID))
		return configsvc.Key{}, false
	}
	return configsvc.Key{Namespace: ns, Group: group, DataID: dataID}, true
}

// ---------- auth handler（design-m3 §6） ----------

type authAPI struct {
	svc *authsvc.Service // 可能 nil（--auth off 时路由不可达）
}

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

func (au *authAPI) handleLogin(w http.ResponseWriter, r *http.Request) {
	if au.svc == nil {
		writeError(w, http.StatusNotImplemented, "auth disabled")
		return
	}
	var req loginRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	token, expiresAt, err := au.svc.Login(req.Username, req.Password)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "invalid credentials")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"token": token, "expiresAt": expiresAt})
}

type userUpsertRequest struct {
	Username   string   `json:"username"`
	Password   string   `json:"password"`
	Role       string   `json:"role"`
	Namespaces []string `json:"namespaces"`
}

type tokenRevokeRequest struct {
	Token string `json:"token"`
}

// handleTokenRevoke 吊销单个 JWT（M8，design-m8 §2.3）：本人可吊销自己的，admin
// 可吊销任何人的；目标 token 仅要求签名可验（已过期/已吊销亦幂等成功）。
func (au *authAPI) handleTokenRevoke(w http.ResponseWriter, r *http.Request) {
	if au.svc == nil {
		writeError(w, http.StatusNotImplemented, "auth disabled")
		return
	}
	id, ok := IdentityFrom(r.Context())
	if !ok {
		writeError(w, http.StatusUnauthorized, "authentication required")
		return
	}
	var req tokenRevokeRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Token == "" {
		writeError(w, http.StatusBadRequest, "token is required")
		return
	}
	if err := au.svc.RevokeToken(r.Context(), id, req.Token); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (au *authAPI) handleUserUpsert(w http.ResponseWriter, r *http.Request) {
	if au.svc == nil {
		writeError(w, http.StatusNotImplemented, "auth disabled")
		return
	}
	var req userUpsertRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	// 用户表为空：允许一次性 bootstrap token 创建首个 admin（§6.3）
	if au.svc.Count() == 0 {
		if !au.svc.ConsumeBootstrapToken(r.Header.Get("X-Bootstrap-Token")) {
			writeError(w, http.StatusUnauthorized, "valid X-Bootstrap-Token required to create the first admin")
			return
		}
	} else {
		id, ok := IdentityFrom(r.Context())
		if !ok || id.Role != authsvc.RoleAdmin {
			writeError(w, http.StatusForbidden, "admin only")
			return
		}
	}
	if err := au.svc.Upsert(r.Context(), "operator", req.Username, req.Password, req.Role, req.Namespaces); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	writeOK(w)
}

func (au *authAPI) handleUserDelete(w http.ResponseWriter, r *http.Request) {
	username := r.URL.Query().Get("username")
	if username == "" {
		writeError(w, http.StatusBadRequest, "username is required")
		return
	}
	if err := au.svc.Delete(r.Context(), "operator", username); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (au *authAPI) handleUserList(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"users": au.svc.List()})
}

// ---------- 命名空间管理（M5，design-m5 §1） ----------

type nsAPI struct {
	ns      *nssvc.Service
	configs *configsvc.Service
	naming  *naming.Service
	auth    *authsvc.Service // nil = 鉴权关闭
}

type namespaceCreateRequest struct {
	Namespace   string `json:"namespace"`
	Name        string `json:"name"`
	Description string `json:"description"`
}

type namespaceItem struct {
	Namespace   string    `json:"namespace"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Implicit    bool      `json:"implicit"`
	CreatedAt   time.Time `json:"createdAt,omitempty"`
}

// requireAdminNS 命名空间是集群级资源，创建/删除仅 admin（design-m5 §1.3）；
// 鉴权关闭时（auth==nil）无身份概念，放行。
func (a *nsAPI) requireAdminNS(w http.ResponseWriter, r *http.Request) bool {
	if a.auth == nil {
		return true
	}
	id, ok := IdentityFrom(r.Context())
	if !ok || id.Role != authsvc.RoleAdmin {
		writeError(w, http.StatusForbidden, "admin only")
		return false
	}
	return true
}

func (a *nsAPI) handleCreate(w http.ResponseWriter, r *http.Request) {
	if !a.requireAdminNS(w, r) {
		return
	}
	var req namespaceCreateRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if !namespaceRe.MatchString(req.Namespace) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid or missing namespace %q", req.Namespace))
		return
	}
	if err := a.ns.Create(r.Context(), nssvc.Namespace{
		ID: req.Namespace, Name: req.Name, Description: req.Description,
	}); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (a *nsAPI) handleDelete(w http.ResponseWriter, r *http.Request) {
	if !a.requireAdminNS(w, r) {
		return
	}
	ns := r.URL.Query().Get("namespace")
	if !namespaceRe.MatchString(ns) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid or missing namespace %q", ns))
		return
	}
	// 删除守卫（design-m5 §1.3）：仍有配置/实例/用户引用时拒绝
	if _, total := a.configs.List(ns, 0, 1); total > 0 {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("namespace %q still has %d configs", ns, total))
		return
	}
	if _, total := a.naming.ListServices(ns, 0, 1); total > 0 {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("namespace %q still has services/instances", ns))
		return
	}
	if a.auth != nil && a.auth.NamespaceUsed(ns) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("namespace %q is still referenced by users", ns))
		return
	}
	if err := a.ns.Delete(r.Context(), ns); err != nil {
		writeAPIError(w, err)
		return
	}
	writeOK(w)
}

func (a *nsAPI) handleList(w http.ResponseWriter, _ *http.Request) {
	items := []namespaceItem{{
		Namespace: "public", Name: "Public", Description: "implicit default namespace", Implicit: true,
	}}
	for _, n := range a.ns.List() {
		items = append(items, namespaceItem{
			Namespace: n.ID, Name: n.Name, Description: n.Description, CreatedAt: n.CreatedAt,
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(items), "items": items})
}

// ---------- 配置导入导出（M5，design-m5 §2.2；强制单命名空间，对齐鉴权粒度） ----------

type exportItem struct {
	Group   string `json:"group"`
	DataID  string `json:"dataId"`
	Content string `json:"content"`
	Format  string `json:"format"`
	Digest  string `json:"digest"`
}

func (cs *csAPI) handleExport(w http.ResponseWriter, r *http.Request) {
	ns := r.URL.Query().Get("namespace")
	if ns == "" {
		writeError(w, http.StatusBadRequest, "namespace is required for export (single-namespace scope)")
		return
	}
	if !namespaceRe.MatchString(ns) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q", ns))
		return
	}
	keys, total := cs.svc.List(ns, 0, 0) // limit<=0 = 不限制
	items := make([]exportItem, 0, len(keys))
	for _, k := range keys {
		cfg, err := cs.svc.Get(k.Namespace, k.Group, k.DataID)
		if err != nil {
			continue // 并发删除的项跳过
		}
		items = append(items, exportItem{
			Group: k.Group, DataID: k.DataID, Content: cfg.Content, Format: cfg.Format, Digest: cfg.Digest,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=mini-nacos-configs-%s.json", ns))
	writeJSON(w, http.StatusOK, map[string]any{
		"exportedAt": time.Now().UTC(), "namespace": ns, "count": total, "items": items,
	})
}

type importItem struct {
	Group   string `json:"group"`
	DataID  string `json:"dataId"`
	Content string `json:"content"`
	Format  string `json:"format"`
}

type configImportRequest struct {
	Namespace string       `json:"namespace"`
	Items     []importItem `json:"items"`
}

const maxImportItems = 1000

func (cs *csAPI) handleImport(w http.ResponseWriter, r *http.Request) {
	var req configImportRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.Namespace == "" {
		req.Namespace = defaultNamespace
	}
	if !namespaceRe.MatchString(req.Namespace) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q", req.Namespace))
		return
	}
	if len(req.Items) == 0 {
		writeError(w, http.StatusBadRequest, "items is required")
		return
	}
	if len(req.Items) > maxImportItems {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("too many items: %d (max %d)", len(req.Items), maxImportItems))
		return
	}
	// 先整体校验，避免半截导入
	for i, it := range req.Items {
		if it.Group == "" {
			it.Group = defaultGroup
			req.Items[i].Group = defaultGroup
		}
		if !groupRe.MatchString(it.Group) || !dataIDRe.MatchString(it.DataID) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid item %d: bad group/dataId", i))
			return
		}
		if len(it.Content) > 256<<10 {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid item %d: content too large", i))
			return
		}
		if it.Format == "" {
			req.Items[i].Format = "text"
		}
		switch req.Items[i].Format {
		case "text", "yaml", "json", "properties":
		default:
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid item %d: bad format %q", i, req.Items[i].Format))
			return
		}
	}
	imported, skipped := 0, 0
	for _, it := range req.Items {
		// 同 digest 跳过：不打 WAL、不触发推送（与单条发布 no-op 语义一致）
		if cfg, err := cs.svc.Get(req.Namespace, it.Group, it.DataID); err == nil &&
			cfg.Digest == configsvc.DigestOf(it.Content) {
			skipped++
			continue
		}
		if err := cs.svc.Publish(r.Context(), configsvc.PublishInput{
			Namespace: req.Namespace, Group: it.Group, DataID: it.DataID,
			Content: it.Content, Format: it.Format,
		}); err != nil {
			writeAPIError(w, err)
			return
		}
		imported++
	}
	writeJSON(w, http.StatusOK, map[string]any{"imported": imported, "skipped": skipped})
}

// ---------- operator status（design-m3 §9） ----------

type opAPI struct {
	cluster ClusterInfo // 可能 nil（单机）
	nodeID  string
	subs    SubscriptionsViewer // 可能 nil（不挂路由）
}

func (op *opAPI) handleStatus(w http.ResponseWriter, r *http.Request) {
	if op.cluster != nil {
		writeJSON(w, http.StatusOK, op.cluster.StatusSnapshot())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"nodeId": op.nodeID, "state": "leader", "mode": "standalone",
		"term": 1, "commitIndex": 0, "lastIndex": 0,
	})
}

func (op *opAPI) handleSubscriptions(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, op.subs.SubscriptionsSnapshot())
}

// ---------- 控制台静态服务（M5，design-m5 §3.1） ----------

// consoleHandler SPA 静态资源：命中文件直接返回，未命中回退 index.html（前端路由）。
// 静态资源本身在 authMiddleware 豁免名单内——页面不含数据，数据经既有鉴权 API 获取。
func consoleHandler(fsys fs.FS) http.Handler {
	fileServer := http.FileServerFS(fsys)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if p == "" || p == "." {
			p = "index.html"
		}
		if _, err := fs.Stat(fsys, p); err != nil {
			r.URL.Path = "/" // SPA 回退：/services 等前端路由统一返回入口页
		}
		fileServer.ServeHTTP(w, r)
	})
}

// ---------- 校验与工具 ----------

// validateInstance 校验注册/注销/心跳共用的实例字段；namespace 缺省补 public（§8）。
func validateInstance(req *instanceRequest) error {
	if req.Namespace == "" {
		req.Namespace = defaultNamespace
	}
	if !namespaceRe.MatchString(req.Namespace) {
		return fmt.Errorf("invalid namespace %q: must match %s", req.Namespace, namespaceRe)
	}
	if !serviceNameRe.MatchString(req.ServiceName) {
		return fmt.Errorf("invalid serviceName %q: must match %s", req.ServiceName, serviceNameRe)
	}
	if net.ParseIP(req.IP) == nil {
		return fmt.Errorf("invalid ip %q", req.IP)
	}
	if req.Port < 1 || req.Port > 65535 {
		return fmt.Errorf("invalid port %d: must be in 1-65535", req.Port)
	}
	if len(req.Metadata) > 16 {
		return fmt.Errorf("invalid metadata: at most 16 entries, got %d", len(req.Metadata))
	}
	for k, v := range req.Metadata {
		if len(k) > 64 || len(v) > 256 {
			return fmt.Errorf("invalid metadata entry %q: key must be <=64 bytes and value <=256 bytes", k)
		}
	}
	switch req.Probe {
	case "", "tcp", "http":
	default:
		return fmt.Errorf("invalid probe %q: must be tcp or http", req.Probe)
	}
	return nil
}

func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodySize)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid json body: "+err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeOK(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, okResponse{OK: true})
}

func writeError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorResponse{Code: status, Message: msg})
}

// writeAPIError 把领域错误映射到 HTTP 状态（§8 错误码表 + M3）。
func writeAPIError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, naming.ErrInstanceNotFound),
		errors.Is(err, naming.ErrServiceNotFound),
		errors.Is(err, configsvc.ErrConfigNotFound),
		errors.Is(err, configsvc.ErrHistoryNotFound),
		errors.Is(err, nssvc.ErrNamespaceNotFound),
		errors.Is(err, authsvc.ErrUserNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, configsvc.ErrNoGray),
		errors.Is(err, configsvc.ErrInvalidRollbackTarget),
		errors.Is(err, nssvc.ErrImplicitNamespace),
		errors.Is(err, authsvc.ErrTokenExpired):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, authsvc.ErrInvalidToken),
		errors.Is(err, authsvc.ErrTokenRevoked):
		writeError(w, http.StatusUnauthorized, err.Error())
	case errors.Is(err, authsvc.ErrForbidden):
		writeError(w, http.StatusForbidden, err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "internal error")
	}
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
