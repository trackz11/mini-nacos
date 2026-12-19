// auth 域：登录、用户管理与 token 吊销 handler 与 DTO。

package server

import (
	"net/http"

	"github.com/trackz11/mini-nacos/internal/authsvc"
)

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
