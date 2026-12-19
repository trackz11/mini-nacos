// 配置导入导出：单命名空间维度的批量导出与导入 handler 与 DTO。

package server

import (
	"fmt"
	"net/http"
	"time"

	"github.com/trackz11/mini-nacos/internal/configsvc"
)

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
