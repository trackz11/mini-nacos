// Package server 承载 REST 路由、中间件、handler 与 DTO（design-m1 §8、design-m2 §7）。
// handler 只做参数校验与 HTTP 翻译，业务逻辑一律在 naming/configsvc。
package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/zelinw/mini-nacos/internal/configsvc"
	"github.com/zelinw/mini-nacos/internal/naming"
)

// maxBodySize 单请求体上限 64KB（§8）。
const maxBodySize = 64 << 10

const (
	defaultNamespace = "public"
	defaultGroup     = "DEFAULT_GROUP"
	// maxConfigContent 单条配置内容上限 256KB（design-m2 §7）
	maxConfigContent = 256 << 10
)

var (
	namespaceRe   = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	serviceNameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)
	groupRe       = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	dataIDRe      = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,256}$`)
)

// API 命名服务 REST 入口。
type API struct {
	svc *naming.Service
	log *slog.Logger
}

// New 返回挂载全部路由的 ServeMux；wsHandler 为 WS 网关（可 nil，测试用）。
func New(namingSvc *naming.Service, configSvc *configsvc.Service, nodeID string,
	wsHandler http.Handler, logger *slog.Logger) *http.ServeMux {
	if logger == nil {
		logger = slog.Default()
	}
	api := &API{svc: namingSvc, log: logger}
	cs := &csAPI{svc: configSvc}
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
	mux.Handle("GET /healthz", NewHealthzHandler(nodeID))
	if wsHandler != nil {
		mux.Handle("GET /ws", wsHandler)
	}
	return mux
}

// ---------- naming DTO 与 handler（M1 已有语义不变） ----------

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

// ---------- config DTO 与 handler（design-m2 §7） ----------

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
	if req.Namespace == "" {
		req.Namespace = defaultNamespace
	}
	if req.Group == "" {
		req.Group = defaultGroup
	}
	if !namespaceRe.MatchString(req.Namespace) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid namespace %q", req.Namespace))
		return
	}
	if !groupRe.MatchString(req.Group) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid group %q", req.Group))
		return
	}
	if !dataIDRe.MatchString(req.DataID) {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid dataId %q", req.DataID))
		return
	}
	if len(req.Content) > maxConfigContent {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("content too large: %d bytes (max %d)", len(req.Content), maxConfigContent))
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
	err := cs.svc.Publish(r.Context(), configsvc.PublishInput{
		Namespace: req.Namespace, Group: req.Group, DataID: req.DataID,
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

// parseKey 解析并校验 GET/DELETE 的 query 参数（namespace/group/dataId）。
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

// writeAPIError 把领域错误映射到 HTTP 状态（§8 错误码表：404/400/500）。
func writeAPIError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, naming.ErrInstanceNotFound),
		errors.Is(err, naming.ErrServiceNotFound),
		errors.Is(err, configsvc.ErrConfigNotFound):
		writeError(w, http.StatusNotFound, err.Error())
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

// WithMiddleware 套上 recover 与请求日志中间件（§8）；auth 中间件 M3 插入。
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
