// namespace 域：命名空间创建/删除/列表与引用守卫。

package server

import (
	"fmt"
	"net/http"
	"time"

	"github.com/trackz11/mini-nacos/internal/authsvc"
	"github.com/trackz11/mini-nacos/internal/configsvc"
	"github.com/trackz11/mini-nacos/internal/naming"
	"github.com/trackz11/mini-nacos/internal/nssvc"
)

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
