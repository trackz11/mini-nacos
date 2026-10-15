// operator 域：节点状态与订阅关系只读视图。

package server

import (
	"net/http"
)

// ---------- operator status（design-m3 §9） ----------

type opAPI struct {
	cluster ClusterInfo // 可能 nil（单机）
	nodeID  string
	subs    SubscriptionsViewer // 可能 nil（不挂路由）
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

func (op *opAPI) handleSubscriptions(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, op.subs.SubscriptionsSnapshot())
}
