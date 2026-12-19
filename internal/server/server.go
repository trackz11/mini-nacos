// Package server 承载 REST 路由、中间件、handler 与 DTO。
// 中间件链（design-m3 §5/§6）：recover → requestLog → auth（--auth 时）→
// forward（集群模式写请求代理到 Leader）→ handler。
package server

import (
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"path"
	"regexp"
	"strings"

	"github.com/trackz11/mini-nacos/internal/authsvc"
	"github.com/trackz11/mini-nacos/internal/configsvc"
	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/metrics"
	"github.com/trackz11/mini-nacos/internal/naming"
	"github.com/trackz11/mini-nacos/internal/nssvc"
	"github.com/trackz11/mini-nacos/internal/ratelimit"
	"github.com/trackz11/mini-nacos/internal/tracing"
)

// maxBodySize 单请求体上限 64KB（§8）。
const maxBodySize = 64<<10 + 256<<10 // 注册小请求与 256KB 配置内容共用通道

const (
	defaultNamespace = "public"
	defaultGroup     = "DEFAULT_GROUP"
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

type okResponse struct {
	OK bool `json:"ok"`
}

type errorResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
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
