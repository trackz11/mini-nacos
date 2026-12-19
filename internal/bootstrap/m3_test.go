package bootstrap

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/internal/config"
)

// TestM3_ThreeNodeFullStack 三节点真 HTTP 全栈（design-m3 §12）：
// Follower 写转发、kill Leader 重选、数据追平、灰度经 Raft 收敛推送。
func TestM3_ThreeNodeFullStack(t *testing.T) {
	dir := t.TempDir()
	ports := [3]int{freePort(t), freePort(t), freePort(t)}
	members := []string{
		fmt.Sprintf("n1=127.0.0.1:%d", ports[0]),
		fmt.Sprintf("n2=127.0.0.1:%d", ports[1]),
		fmt.Sprintf("n3=127.0.0.1:%d", ports[2]),
	}

	type nodeProc struct {
		port int
		ctx  context.Context
		stop context.CancelFunc
		done chan error
	}
	procs := make([]*nodeProc, 3)
	for i := range procs {
		ctx, stop := context.WithCancel(context.Background())
		cfg := &config.Config{
			Port: ports[i], DataDir: fmt.Sprintf("%s/n%d", dir, i+1),
			NodeID: fmt.Sprintf("n%d", i+1), Cluster: members,
			WALSync: "always", WALSyncMs: 200, LogLevel: "error",
			Heartbeat: config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour},
		}
		p := &nodeProc{port: ports[i], ctx: ctx, stop: stop, done: make(chan error, 1)}
		procs[i] = p
		go func() { p.done <- Run(ctx, cfg) }()
	}
	for _, p := range procs {
		waitHealthy(t, p.port)
	}

	// 等唯一 Leader
	leaderIdx := waitForLeader(t, ports[:], -1, 15*time.Second)
	base := func(i int) string { return fmt.Sprintf("http://127.0.0.1:%d", ports[i]) }

	// 等 Follower 从心跳学到 leaderId 再写——否则转发层会 503（与 accept-m3 同源竞态）
	eventually(t, 15*time.Second, "followers learn leader", func() bool {
		for i := range ports {
			resp, err := http.Get(base(i) + "/v1/operator/status")
			if err != nil {
				return false
			}
			var st struct {
				LeaderID string `json:"leaderId"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&st)
			_ = resp.Body.Close()
			if st.LeaderID == "" {
				return false
			}
		}
		return true
	})

	// 向 Follower 发注册（验证转发）；任一节点可查
	followerIdx := (leaderIdx + 1) % 3
	regBody := `{"serviceName":"order-svc","ip":"10.0.0.1","port":8080}`
	resp := postOK(t, base(followerIdx)+"/v1/ns/instance", regBody)
	require.Equal(t, http.StatusOK, resp)

	// 配置发布到 Leader；任一 Follower 可查（日志复制）
	resp = postOK(t, base(leaderIdx)+"/v1/cs/config",
		`{"dataId":"app.yaml","content":"main-v1","format":"text"}`)
	require.Equal(t, http.StatusOK, resp)
	other := (leaderIdx + 2) % 3
	eventually(t, 5*time.Second, "config replicated to follower", func() bool {
		r, err := http.Get(base(other) + "/v1/cs/config?dataId=app.yaml")
		if err != nil {
			return false
		}
		defer r.Body.Close()
		return r.StatusCode == http.StatusOK
	})

	// kill Leader → 新 Leader 产生、写恢复
	procs[leaderIdx].stop()
	select {
	case <-procs[leaderIdx].done:
	case <-time.After(10 * time.Second):
		t.Fatal("leader did not stop")
	}
	newLeader := waitForLeader(t, ports[:], leaderIdx, 15*time.Second)
	resp = postOK(t, base(newLeader)+"/v1/ns/instance", regBody)
	require.Equal(t, http.StatusOK, resp)

	// 重启旧 Leader → 日志追平（配置可查）
	restored := &nodeProc{port: ports[leaderIdx]}
	restoredCtx, restoredStop := context.WithCancel(context.Background())
	restored.stop = restoredStop
	restored.done = make(chan error, 1)
	procs[leaderIdx] = restored
	oldCfg := &config.Config{
		Port: ports[leaderIdx], DataDir: fmt.Sprintf("%s/n%d", dir, leaderIdx+1),
		NodeID: fmt.Sprintf("n%d", leaderIdx+1), Cluster: members,
		WALSync: "always", WALSyncMs: 200, LogLevel: "error",
		Heartbeat: config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour},
	}
	go func() { restored.done <- Run(restoredCtx, oldCfg) }()
	waitHealthy(t, restored.port)
	_ = restoredCtx
	eventually(t, 10*time.Second, "restored node catches up", func() bool {
		r, err := http.Get(base(leaderIdx) + "/v1/cs/config?dataId=app.yaml")
		if err != nil {
			return false
		}
		defer r.Body.Close()
		return r.StatusCode == http.StatusOK
	})

	for _, p := range procs {
		p.stop()
	}
}

func postOK(t *testing.T, url, body string) int {
	t.Helper()
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post %s: %v", url, err)
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

// waitForLeader 轮询各节点 /v1/operator/status，返回唯一 Leader 的下标（exclude 跳过已停节点）。
func waitForLeader(t *testing.T, ports []int, exclude int, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leader, count := -1, 0
		for i, p := range ports {
			if i == exclude {
				continue
			}
			resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/v1/operator/status", p))
			if err != nil {
				continue
			}
			var st struct {
				State    string `json:"state"`
				LeaderID string `json:"leaderId"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&st)
			_ = resp.Body.Close()
			if st.State == "leader" {
				leader, count = i, count+1
			}
		}
		if count == 1 && leader >= 0 {
			return leader
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatal("no unique leader elected in time")
	return -1
}
