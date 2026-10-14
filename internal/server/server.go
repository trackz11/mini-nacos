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
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/zelinw/mini-nacos/internal/authsvc"
	"github.com/zelinw/mini-nacos/internal/configsvc"
	"github.com/zelinw/mini-nacos/internal/consensus"
	"github.com/zelinw/mini-nacos/internal/metrics"
	"github.com/zelinw/mini-nacos/internal/naming"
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

// Options 装配参数；nil 字段按能力缺失处理（不挂路由/不启用中间件）。
type Options struct {
	Naming      *naming.Service
	Config      *configsvc.Service
	Auth        *authsvc.Service // nil = 鉴权关闭（--auth off）
	NodeID      string
	WSHandler   http.Handler                 // /ws
	RaftHandler http.Handler                 // /raft/*（绕过业务鉴权：节点间信任由部署网络保障）
	Cluster     ClusterInfo                  // nil = 单机模式（不转发）
	Reader      consensus.LinearizableReader // nil = 业务读不做 ReadIndex（纯本地读）
	Metrics     *metrics.Registry            // nil = 不挂 /metrics、不打点
	Logger      *slog.Logger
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
	op := &opAPI{cluster: o.Cluster, nodeID: o.NodeID}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/ns/instance", api.handleRegister)
	mux.HandleFunc("DELETE /v1/ns/instance", api.handleDeregister)
	mux.HandleFunc("PUT /v1/ns/beat", api.handleBeat)
	mux.HandleFunc("GET /v1/ns/instance/list", api.handleInstanceList)
	mux.HandleFunc("GET /v1/ns/service/list", api.handleServiceList)
	mux.HandleFunc("POST /v1/cs/config", cs.handlePublish)
	mux.HandleFunc("GET /v1/cs/config", cs.handleGet)
	mux.HandleFunc("DELETE /v1/cs/config", cs.handleDelete)
	mux.HandleFunc("GET /v1/cs/config/list", cs.handleList)
	mux.HandleFunc("GET /v1/cs/config/history", cs.handleHistory)
	mux.HandleFunc("POST /v1/cs/config/rollback", cs.handleRollback)
	mux.HandleFunc("POST /v1/cs/config/beta", cs.handleBetaPublish)
	mux.HandleFunc("POST /v1/cs/config/beta/release", cs.handleBetaRelease)
	mux.HandleFunc("POST /v1/cs/config/beta/abandon", cs.handleBetaAbandon)
	mux.HandleFunc("POST /v1/auth/login", au.handleLogin)
	mux.HandleFunc("POST /v1/auth/user", au.handleUserUpsert)
	mux.HandleFunc("DELETE /v1/auth/user", au.handleUserDelete)
	mux.HandleFunc("GET /v1/auth/user/list", au.handleUserList)
	mux.HandleFunc("GET /v1/operator/status", op.handleStatus)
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

	var h http.Handler = mux
	h = linearizeMiddleware(h, o.Reader, logger, o.Metrics)
	h = forwardMiddleware(h, o.Cluster, o.NodeID, logger)
	h = authMiddleware(h, &o, logger)
	h = WithMiddleware(h, logger)
	h = requestMetrics(h, o.Metrics)
	return h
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
		// /metrics 与 healthz 同级放开（运维端点，生产部署由网络层保护）
		if path == "/healthz" || path == "/metrics" || path == "/v1/auth/login" || len(path) >= 6 && path[:6] == "/raft/" {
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

// ---------- operator status（design-m3 §9） ----------

type opAPI struct {
	cluster ClusterInfo // 可能 nil（单机）
	nodeID  string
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
		errors.Is(err, authsvc.ErrUserNotFound):
		writeError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, configsvc.ErrNoGray),
		errors.Is(err, configsvc.ErrInvalidRollbackTarget):
		writeError(w, http.StatusBadRequest, err.Error())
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
				slog.String("remote", r.RemoteAddr))
		}()
		next.ServeHTTP(rec, r)
	})
}
