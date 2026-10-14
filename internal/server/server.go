// Package server 承载 REST 路由、中间件、handler 与 DTO（规格 §8）。
// handler 只做参数校验与 HTTP 翻译，业务逻辑一律在 naming.Service。
package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"github.com/zelinw/mini-nacos/internal/naming"
)

// maxBodySize 单请求体上限 64KB（§8）。
const maxBodySize = 64 << 10

const defaultNamespace = "public"

var (
	namespaceRe   = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	serviceNameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)
)

// API 命名服务 REST 入口。
type API struct {
	svc *naming.Service
	log *slog.Logger
}

// New 返回挂载全部 M1 路由的 ServeMux；调用方再套 WithMiddleware。
func New(svc *naming.Service, nodeID string, logger *slog.Logger) *http.ServeMux {
	if logger == nil {
		logger = slog.Default()
	}
	api := &API{svc: svc, log: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/ns/instance", api.handleRegister)
	mux.HandleFunc("DELETE /v1/ns/instance", api.handleDeregister)
	mux.HandleFunc("PUT /v1/ns/beat", api.handleBeat)
	mux.HandleFunc("GET /v1/ns/instance/list", api.handleInstanceList)
	mux.HandleFunc("GET /v1/ns/service/list", api.handleServiceList)
	mux.Handle("GET /healthz", NewHealthzHandler(nodeID))
	return mux
}

// DTO（§8 请求/响应 JSON 形状）。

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
	case errors.Is(err, naming.ErrInstanceNotFound), errors.Is(err, naming.ErrServiceNotFound):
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
