// healthz 域：存活探针 handler。

package server

import (
	"encoding/json"
	"net/http"
)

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
