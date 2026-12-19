// config 域：配置发布/查询/删除/列表、灰度发布、历史与回滚 handler 与 DTO。

package server

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/trackz11/mini-nacos/internal/configsvc"
)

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
