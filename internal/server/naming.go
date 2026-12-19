// naming 域：服务实例注册/注销/心跳/发现/权重调拨 handler 与 DTO。

package server

import (
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/trackz11/mini-nacos/internal/naming"
)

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
