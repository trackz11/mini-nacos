package server

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/trackz11/mini-nacos/internal/authsvc"
	"github.com/trackz11/mini-nacos/internal/config"
	"github.com/trackz11/mini-nacos/internal/configsvc"
	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/metrics"
	"github.com/trackz11/mini-nacos/internal/naming"
	"github.com/trackz11/mini-nacos/internal/nssvc"
	"github.com/trackz11/mini-nacos/internal/tracing"
)

// fakeCons 提交即应用，模拟 standalone 的服务态路径。
type fakeCons struct{ sm consensus.StateMachine }

func (f *fakeCons) Propose(_ context.Context, cmd consensus.Command) error { return f.sm.Apply(cmd) }
func (f *fakeCons) LeaderAddr() string                                     { return "fake" }
func (f *fakeCons) Close() error                                           { return nil }

func newTestServer(t *testing.T) (*httptest.Server, *naming.Service, *configsvc.Service) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	hb := config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour}
	svc := naming.New(hb, nil, log)
	svc.BindConsensus(&fakeCons{sm: svc})
	cfgSvc := configsvc.New(log)
	cfgSvc.BindConsensus(&fakeCons{sm: cfgSvc})
	ts := httptest.NewServer(New(Options{
		Naming: svc, Config: cfgSvc, NodeID: "solo",
		Tracer: tracing.Default(), Logger: log,
	}))
	t.Cleanup(ts.Close)
	return ts, svc, cfgSvc
}

func doJSON(t *testing.T, method, url string, body any) (*http.Response, string) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(t, err)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, rd)
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp, string(raw)
}

func regBody(serviceName, ip string, port int) map[string]any {
	return map[string]any{"serviceName": serviceName, "ip": ip, "port": port, "weight": 1}
}

// TestHandler_Validation 表驱动覆盖 §8 校验规则，失败返回 400 且消息带字段名。
func TestHandler_Validation(t *testing.T) {
	ts, _, _ := newTestServer(t)
	valid := regBody("order-svc", "10.0.0.1", 8080)

	cases := []struct {
		name   string
		mutate func(m map[string]any)
		field  string
	}{
		{"missing serviceName", func(m map[string]any) { delete(m, "serviceName") }, "serviceName"},
		{"bad serviceName", func(m map[string]any) { m["serviceName"] = "a b!" }, "serviceName"},
		{"bad namespace", func(m map[string]any) { m["namespace"] = "ns with space" }, "namespace"},
		{"bad ip", func(m map[string]any) { m["ip"] = "999.1.1.1" }, "ip"},
		{"port zero", func(m map[string]any) { m["port"] = 0 }, "port"},
		{"port too large", func(m map[string]any) { m["port"] = 65536 }, "port"},
		{"weight too large", func(m map[string]any) { m["weight"] = 1000.5 }, "weight"},
		{"metadata overflow", func(m map[string]any) {
			md := map[string]string{}
			for i := 0; i < 17; i++ {
				md[string(rune('a'+i))] = "v"
			}
			m["metadata"] = md
		}, "metadata"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := regBody("order-svc", "10.0.0.1", 8080)
			_ = valid
			tc.mutate(body)
			resp, raw := doJSON(t, http.MethodPost, ts.URL+"/v1/ns/instance", body)
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			require.Contains(t, raw, tc.field)
		})
	}

	t.Run("broken json", func(t *testing.T) {
		// 发送 JSON 字符串字面量 "{"：解码到 instanceRequest 结构体必然失败
		resp, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/ns/instance", "{")
		require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	})
}

// TestHandler_RegisterListDeregister 注册→列表→心跳→注销全链路（§11 handler 用例）。
func TestHandler_RegisterListDeregister(t *testing.T) {
	ts, svc, _ := newTestServer(t)

	for _, port := range []int{8081, 8082, 8083} {
		resp, raw := doJSON(t, http.MethodPost, ts.URL+"/v1/ns/instance", regBody("order-svc", "10.0.0.1", port))
		require.Equal(t, http.StatusOK, resp.StatusCode, raw)
		require.JSONEq(t, `{"ok":true}`, raw)
	}

	listURL := ts.URL + "/v1/ns/instance/list?serviceName=order-svc"
	resp, raw := doJSON(t, http.MethodGet, listURL, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var lr instanceListResponse
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	require.Equal(t, 3, lr.Count)
	require.Equal(t, 3, lr.HealthyCount)
	require.Equal(t, []int{8081, 8082, 8083},
		[]int{lr.Instances[0].Port, lr.Instances[1].Port, lr.Instances[2].Port}, "sorted by key")

	// 直接经状态机把 8082 置为不健康，验证 healthyOnly 过滤
	cmd, err := consensus.NewCommand(consensus.CmdMarkUnhealthy, naming.HealthPayload{
		Key:     naming.InstanceKey{Namespace: "public", ServiceName: "order-svc", IP: "10.0.0.1", Port: 8082},
		Healthy: false, Reason: "ttl",
	})
	require.NoError(t, err)
	require.NoError(t, svc.Apply(cmd))

	_, raw = doJSON(t, http.MethodGet, listURL+"&healthyOnly=true", nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	require.Equal(t, 2, lr.Count, "unhealthy filtered by healthyOnly")

	// 心跳：存在 → 200；未知 → 404（SDK 重注册信号）
	resp, _ = doJSON(t, http.MethodPut, ts.URL+"/v1/ns/beat", regBody("order-svc", "10.0.0.1", 8081))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodPut, ts.URL+"/v1/ns/beat", regBody("order-svc", "10.9.9.9", 1))
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// 注销：成功后重复注销 404
	resp, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/ns/instance", regBody("order-svc", "10.0.0.1", 8081))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/ns/instance", regBody("order-svc", "10.0.0.1", 8081))
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	_, raw = doJSON(t, http.MethodGet, listURL, nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	require.Equal(t, 2, lr.Count)

	// 查询不存在的服务 → 404
	resp, _ = doJSON(t, http.MethodGet, ts.URL+"/v1/ns/instance/list?serviceName=no-such", nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

// TestHandler_ServiceList 服务列表与分页。
func TestHandler_ServiceList(t *testing.T) {
	ts, _, _ := newTestServer(t)
	for _, reg := range []map[string]any{
		regBody("svc-a", "10.0.0.1", 8080),
		regBody("svc-b", "10.0.0.2", 8080),
	} {
		resp, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/ns/instance", reg)
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	_, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/ns/service/list", nil)
	var sr serviceListResponse
	require.NoError(t, json.Unmarshal([]byte(raw), &sr))
	require.Equal(t, 2, sr.Count)
	require.Equal(t, []string{"svc-a", "svc-b"}, sr.Services)

	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/ns/service/list?page=2&pageSize=1", nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &sr))
	require.Equal(t, 2, sr.Count)
	require.Equal(t, []string{"svc-b"}, sr.Services)
}

// TestMiddleware_RecoversFromPanic recover 中间件把 handler panic 兜底为 500，
// 而不是让连接裸断（§8 中间件链）。
func TestMiddleware_RecoversFromPanic(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	boom := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { panic("boom") })
	ts := httptest.NewServer(WithMiddleware(boom, log))
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	var e errorResponse
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&e))
	require.Equal(t, http.StatusInternalServerError, e.Code)
}

// TestConfigEndpoints 配置 CRUD 全链路与校验（design-m2 §7）。
func TestConfigEndpoints(t *testing.T) {
	ts, _, _ := newTestServer(t)

	pub := func(body map[string]any) *http.Response {
		resp, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config", body)
		return resp
	}

	// 发布与查询（缺省 namespace/group 补齐）
	resp := pub(map[string]any{"dataId": "app.yaml", "content": "replicas: 1", "format": "yaml"})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config?dataId=app.yaml", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var cfg configsvc.Config
	require.NoError(t, json.Unmarshal([]byte(raw), &cfg))
	require.Equal(t, "replicas: 1", cfg.Content)
	require.Equal(t, "yaml", cfg.Format)
	require.Equal(t, "public", cfg.Namespace)
	require.Equal(t, "DEFAULT_GROUP", cfg.Group)
	require.NotEmpty(t, cfg.Digest)

	// 同内容重复发布幂等；更新后内容变化
	require.Equal(t, http.StatusOK, pub(map[string]any{"dataId": "app.yaml", "content": "replicas: 1"}).StatusCode)
	require.Equal(t, http.StatusOK, pub(map[string]any{"dataId": "app.yaml", "content": "replicas: 2"}).StatusCode)
	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config?dataId=app.yaml", nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &cfg))
	require.Equal(t, "replicas: 2", cfg.Content)

	// 列表
	resp, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config/list", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var lr configListResponse
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	require.Equal(t, 1, lr.Count)
	require.Equal(t, "app.yaml", lr.Items[0].DataID)

	// 删除与 404
	resp, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/cs/config?dataId=app.yaml", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config?dataId=app.yaml", nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/cs/config?dataId=app.yaml", nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// 校验：非法 dataId / 超大内容 / 非法 format
	require.Equal(t, http.StatusBadRequest, pub(map[string]any{"dataId": "bad id!", "content": "x"}).StatusCode)
	require.Equal(t, http.StatusBadRequest,
		pub(map[string]any{"dataId": "ok.yaml", "content": strings.Repeat("a", 256<<10+1)}).StatusCode)
	require.Equal(t, http.StatusBadRequest,
		pub(map[string]any{"dataId": "ok.yaml", "content": "x", "format": "xml"}).StatusCode)
}

// ---------- M3：认证与转发 ----------

// fakeCluster 转发测试用 ClusterInfo。
type fakeCluster struct {
	leader bool
	addr   string
}

func (f fakeCluster) IsLeader() bool     { return f.leader }
func (f fakeCluster) LeaderAddr() string { return f.addr }
func (f fakeCluster) StatusSnapshot() any {
	return map[string]any{"state": "fake", "leader": f.addr}
}

func newAuthServer(t *testing.T) (*httptest.Server, *authsvc.Service) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	hb := config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour}
	svc := naming.New(hb, nil, log)
	svc.BindConsensus(&fakeCons{sm: svc})
	cfgSvc := configsvc.New(log)
	cfgSvc.BindConsensus(&fakeCons{sm: cfgSvc})
	authSvc := authsvc.New([]byte("test-secret"), log)
	authSvc.BindConsensus(&fakeCons{sm: authSvc})
	ts := httptest.NewServer(New(Options{Naming: svc, Config: cfgSvc, Auth: authSvc, NodeID: "solo", Logger: log}))
	t.Cleanup(ts.Close)
	return ts, authSvc
}

// TestAuth_LoginRolesAndBootstrap 认证全链路：bootstrap token 建首 admin、
// login 换 token、角色 401/403（design-m3 §12）。
func TestAuth_LoginRolesAndBootstrap(t *testing.T) {
	ts, authSvc := newAuthServer(t)
	post := func(path string, body any, hdr map[string]string) *http.Response {
		resp, _ := doJSONWithHeader(t, http.MethodPost, ts.URL+path, body, hdr)
		return resp
	}

	// 无 token → 401；healthz 豁免
	resp, _ := doJSON(t, http.MethodGet, ts.URL+"/v1/ns/service/list", nil)
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodGet, ts.URL+"/healthz", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// 错误密码 → 401
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/auth/login", map[string]string{"username": "admin", "password": "bad"})
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	// bootstrap token 创建首个 admin；token 一次性
	boot := authSvc.IssueBootstrapToken()
	resp = post("/v1/auth/user",
		map[string]any{"username": "admin", "password": "secret123", "role": "admin"},
		map[string]string{"X-Bootstrap-Token": boot})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp = post("/v1/auth/user",
		map[string]any{"username": "x", "password": "secret123", "role": "reader"},
		map[string]string{"X-Bootstrap-Token": boot})
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	// login → admin token；创建 reader
	resp, raw := doJSON(t, http.MethodPost, ts.URL+"/v1/auth/login", map[string]string{"username": "admin", "password": "secret123"})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var lr struct {
		Token string `json:"token"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	adminHdr := map[string]string{"Authorization": "Bearer " + lr.Token}

	resp = post("/v1/auth/user",
		map[string]any{"username": "reader1", "password": "secret123", "role": "reader", "namespaces": []string{"public"}}, adminHdr)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// reader：读 OK、写 403、用户管理 403
	_, rr := doJSON(t, http.MethodPost, ts.URL+"/v1/auth/login", map[string]string{"username": "reader1", "password": "secret123"})
	require.NoError(t, json.Unmarshal([]byte(rr), &lr))
	readerHdr := map[string]string{"Authorization": "Bearer " + lr.Token}

	resp, _ = doJSONWithHeader(t, http.MethodGet, ts.URL+"/v1/ns/service/list", nil, readerHdr)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, _ = doJSONWithHeader(t, http.MethodPost, ts.URL+"/v1/ns/instance",
		map[string]any{"serviceName": "svc", "ip": "10.0.0.1", "port": 8080}, readerHdr)
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	resp = post("/v1/auth/user", map[string]any{"username": "z", "password": "secret123", "role": "reader"}, readerHdr)
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
}

// TestForward_WriteProxy Follower 写请求代理到 Leader、无 Leader 503。
func TestForward_WriteProxy(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	hb := config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour}
	mkSrv := func(cluster fakeCluster) *httptest.Server {
		svc := naming.New(hb, nil, log)
		svc.BindConsensus(&fakeCons{sm: svc})
		cfgSvc := configsvc.New(log)
		cfgSvc.BindConsensus(&fakeCons{sm: cfgSvc})
		ts := httptest.NewServer(New(Options{Naming: svc, Config: cfgSvc, NodeID: "f", Cluster: cluster, Logger: log}))
		t.Cleanup(ts.Close)
		return ts
	}
	leaderTS := mkSrv(fakeCluster{leader: true})
	leaderAddr := strings.TrimPrefix(leaderTS.URL, "http://")
	followerTS := mkSrv(fakeCluster{leader: false, addr: leaderAddr})
	noLeaderTS := mkSrv(fakeCluster{leader: false})

	// 打到 Follower 的注册被代理到 Leader
	resp, _ := doJSON(t, http.MethodPost, followerTS.URL+"/v1/ns/instance",
		map[string]any{"serviceName": "fwd-svc", "ip": "10.0.0.1", "port": 8080})
	require.Equal(t, http.StatusOK, resp.StatusCode, "write on follower should proxy to leader")
	resp, raw := doJSON(t, http.MethodGet, leaderTS.URL+"/v1/ns/instance/list?serviceName=fwd-svc", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, raw, "10.0.0.1")

	// GET 不转发（本地最终一致读）：本测试中 follower 的状态机与 leader 无日志关联，
	// 本地查不到刚代理写入的实例 → 404 属预期
	resp, _ = doJSON(t, http.MethodGet, followerTS.URL+"/v1/ns/instance/list?serviceName=fwd-svc", nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// 选举中 → 503
	resp, _ = doJSON(t, http.MethodPost, noLeaderTS.URL+"/v1/ns/instance",
		map[string]any{"serviceName": "x", "ip": "10.0.0.2", "port": 8080})
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
}

func doJSONWithHeader(t *testing.T, method, url string, body any, hdr map[string]string) (*http.Response, string) {
	t.Helper()
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		require.NoError(t, err)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, rd)
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	_ = resp.Body.Close()
	return resp, string(raw)
}

// TestConfigHistoryAndRollback 历史/回滚端点全链路（design-m4 §1）。
func TestConfigHistoryAndRollback(t *testing.T) {
	ts, _, _ := newTestServer(t)
	pub := func(content string) {
		resp, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config",
			map[string]any{"dataId": "app.yaml", "content": content})
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	pub("v1")
	pub("v1") // 同内容 no-op：不记历史
	pub("v2")

	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config/history?dataId=app.yaml", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var hr historyResponse
	require.NoError(t, json.Unmarshal([]byte(raw), &hr))
	require.Equal(t, 2, hr.Count, "same-digest publish must not be recorded")
	require.Equal(t, uint64(2), hr.Items[0].Version, "newest first")
	require.Equal(t, "publish", hr.Items[0].Type)

	// 回滚到 v1：内容恢复，历史新增一条 publish
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config/rollback",
		map[string]any{"dataId": "app.yaml", "version": 1})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config?dataId=app.yaml", nil)
	var cfg configsvc.Config
	require.NoError(t, json.Unmarshal([]byte(raw), &cfg))
	require.Equal(t, "v1", cfg.Content)
	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config/history?dataId=app.yaml", nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &hr))
	require.Equal(t, 3, hr.Count)

	// 错误分支：未知版本 404；version 缺失 400；未知配置 404
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config/rollback",
		map[string]any{"dataId": "app.yaml", "version": 999})
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config/rollback", map[string]any{"dataId": "app.yaml"})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config/history?dataId=no-such", nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// 删除记录不可作为回滚目标：发布→删除→回滚到 delete 条目 → 400
	pub("v3")
	resp, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/cs/config?dataId=app.yaml", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config/history?dataId=app.yaml", nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &hr))
	var deleteVersion uint64
	for _, it := range hr.Items {
		if it.Type == "delete" {
			deleteVersion = it.Version
		}
	}
	require.NotZero(t, deleteVersion)
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config/rollback",
		map[string]any{"dataId": "app.yaml", "version": deleteVersion})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// ---------- M6：服务级元数据 / 权重热调 / 持久实例（design-m6） ----------

func TestServiceInfoAndWeightEndpoints(t *testing.T) {
	ts, svc, _ := newTestServer(t)
	for _, port := range []int{8081, 8082, 8083} {
		resp, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/ns/instance", regBody("order-svc", "10.0.0.1", port))
		require.Equal(t, http.StatusOK, resp.StatusCode)
	}

	// 服务信息：初始默认（threshold 0）+ 计数
	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/ns/service?serviceName=order-svc", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var si serviceInfoResponse
	require.NoError(t, json.Unmarshal([]byte(raw), &si))
	require.Equal(t, float64(0), si.ProtectThreshold)
	require.Equal(t, 3, si.Count)
	require.Equal(t, 3, si.HealthyCount)

	// 更新 threshold（带持久实例注册一并验证）
	resp, _ = doJSON(t, http.MethodPut, ts.URL+"/v1/ns/service",
		map[string]any{"serviceName": "order-svc", "protectThreshold": 0.5, "metadata": map[string]string{"team": "core"}})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/ns/service?serviceName=order-svc", nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &si))
	require.Equal(t, 0.5, si.ProtectThreshold)
	require.Equal(t, "core", si.Metadata["team"])

	// 越界 threshold 400；未知服务 GET 404
	resp, _ = doJSON(t, http.MethodPut, ts.URL+"/v1/ns/service",
		map[string]any{"serviceName": "order-svc", "protectThreshold": 1.5})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodGet, ts.URL+"/v1/ns/service?serviceName=no-such", nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// 防雪崩：再标一个不健康（2 个 DOWN，ratio 1/3 < 0.5）→ healthyOnly 返回全部 3 条
	cmd, err := consensus.NewCommand(consensus.CmdMarkUnhealthy, naming.HealthPayload{
		Key: naming.InstanceKey{Namespace: "public", ServiceName: "order-svc", IP: "10.0.0.1", Port: 8082}, Healthy: false, Reason: "ttl",
	})
	require.NoError(t, err)
	require.NoError(t, svc.Apply(cmd))
	cmd, err = consensus.NewCommand(consensus.CmdMarkUnhealthy, naming.HealthPayload{
		Key: naming.InstanceKey{Namespace: "public", ServiceName: "order-svc", IP: "10.0.0.1", Port: 8083}, Healthy: false, Reason: "ttl",
	})
	require.NoError(t, err)
	require.NoError(t, svc.Apply(cmd))
	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/ns/instance/list?serviceName=order-svc&healthyOnly=true", nil)
	var lr instanceListResponse
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	require.Equal(t, 3, lr.Count, "protectThreshold must return all instances to prevent avalanche")
	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/ns/instance/list?serviceName=order-svc", nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	require.Equal(t, 3, lr.Count)

	// 权重热调：改 8081 权重 → 列表可见；未知实例 404；越界 400
	resp, _ = doJSON(t, http.MethodPut, ts.URL+"/v1/ns/instance/weight",
		map[string]any{"serviceName": "order-svc", "ip": "10.0.0.1", "port": 8081, "weight": 2.5})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, raw = doJSON(t, http.MethodGet, ts.URL+"/v1/ns/instance/list?serviceName=order-svc", nil)
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	for _, in := range lr.Instances {
		if in.Port == 8081 {
			require.Equal(t, 2.5, in.Weight)
			require.False(t, in.Persistent)
		}
	}
	resp, _ = doJSON(t, http.MethodPut, ts.URL+"/v1/ns/instance/weight",
		map[string]any{"serviceName": "order-svc", "ip": "10.9.9.9", "port": 1, "weight": 1})
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodPut, ts.URL+"/v1/ns/instance/weight",
		map[string]any{"serviceName": "order-svc", "ip": "10.0.0.1", "port": 8081, "weight": 0})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

// TestPersistentInstanceRegister 持久实例注册：persistent 标志回显、probe 校验、Beat no-op。
func TestPersistentInstanceRegister(t *testing.T) {
	ts, _, _ := newTestServer(t)

	resp, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/ns/instance", map[string]any{
		"serviceName": "db-svc", "ip": "127.0.0.1", "port": 8848, "persistent": true, "probe": "http",
	})
	require.Equal(t, http.StatusOK, resp.StatusCode)

	_, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/ns/instance/list?serviceName=db-svc", nil)
	var lr instanceListResponse
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	require.Equal(t, 1, lr.Count)
	require.True(t, lr.Instances[0].Persistent)
	require.Equal(t, "http", lr.Instances[0].Probe)

	// 非法 probe 400
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/ns/instance", map[string]any{
		"serviceName": "db-svc", "ip": "127.0.0.1", "port": 1, "persistent": true, "probe": "grpc",
	})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	// Beat 持久实例：no-op 返回 200（SDK 心跳循环兼容）
	resp, _ = doJSON(t, http.MethodPut, ts.URL+"/v1/ns/beat", regBody("db-svc", "127.0.0.1", 8848))
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

// ---------- M8：token 吊销端点（design-m8 §2.3） ----------

// randPassword 测试口令每次随机生成（安全约束：源码不落可用凭据字面量）。
func randPassword(t *testing.T) string {
	t.Helper()
	buf := make([]byte, 12)
	_, err := rand.Read(buf)
	require.NoError(t, err)
	return hex.EncodeToString(buf)
}

func TestTokenRevokeEndpoint(t *testing.T) {
	ts, authSvc := newAuthServer(t)
	pass := randPassword(t)

	// 建 admin 与 operator 两个用户并登录拿 token
	boot := authSvc.IssueBootstrapToken()
	_, _ = doJSONWithHeader(t, http.MethodPost, ts.URL+"/v1/auth/user",
		map[string]any{"username": "admin", "password": pass, "role": "admin"},
		map[string]string{"X-Bootstrap-Token": boot})
	login := func(user string) string {
		_, raw := doJSON(t, http.MethodPost, ts.URL+"/v1/auth/login",
			map[string]string{"username": user, "password": pass})
		var lr struct {
			Token string `json:"token"`
		}
		require.NoError(t, json.Unmarshal([]byte(raw), &lr))
		return lr.Token
	}
	adminToken := login("admin")

	_, _ = doJSONWithHeader(t, http.MethodPost, ts.URL+"/v1/auth/user",
		map[string]any{"username": "op1", "password": pass, "role": "operator", "namespaces": []string{"public"}},
		map[string]string{"Authorization": "Bearer " + adminToken})
	opToken := login("op1")

	// 本人自吊销 → 该 token 立即 401
	resp, _ := doJSONWithHeader(t, http.MethodPost, ts.URL+"/v1/auth/token/revoke",
		map[string]string{"token": opToken}, map[string]string{"Authorization": "Bearer " + opToken})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, _ = doJSONWithHeader(t, http.MethodGet, ts.URL+"/v1/ns/service/list", nil,
		map[string]string{"Authorization": "Bearer " + opToken})
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	// 越权：operator 吊销 admin 的 token → 403；admin 吊销别人的 → 200 且生效
	opToken2 := login("op1")
	resp, _ = doJSONWithHeader(t, http.MethodPost, ts.URL+"/v1/auth/token/revoke",
		map[string]string{"token": adminToken}, map[string]string{"Authorization": "Bearer " + opToken2})
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	resp, _ = doJSONWithHeader(t, http.MethodPost, ts.URL+"/v1/auth/token/revoke",
		map[string]string{"token": opToken2}, map[string]string{"Authorization": "Bearer " + adminToken})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, _ = doJSONWithHeader(t, http.MethodGet, ts.URL+"/v1/ns/service/list", nil,
		map[string]string{"Authorization": "Bearer " + opToken2})
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	// 删除用户 → 其存量 token 立即失效（水位）
	opToken3 := login("op1")
	resp, _ = doJSONWithHeader(t, http.MethodDelete, ts.URL+"/v1/auth/user?username=op1", nil,
		map[string]string{"Authorization": "Bearer " + adminToken})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, _ = doJSONWithHeader(t, http.MethodGet, ts.URL+"/v1/ns/service/list", nil,
		map[string]string{"Authorization": "Bearer " + opToken3})
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
}

// ---------- M7：trace 与限流中间件（design-m7 §2/§3） ----------

// fakeLimiter 可编程限流器：deny 中的 key 拒绝。
type fakeLimiter struct{ deny map[string]bool }

func (f *fakeLimiter) Allow(key string) bool { return !f.deny[key] }

func TestTraceMiddleware(t *testing.T) {
	ts, _, _ := newTestServer(t)
	tr := tracing.Default()

	// 无入站头 → 生成并回写
	resp, _ := doJSON(t, http.MethodGet, ts.URL+"/healthz", nil)
	id := resp.Header.Get(tr.Header())
	require.NotEmpty(t, id)
	require.Len(t, id, 32)

	// 合法入站 id → 沿用回显
	req, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
	req.Header.Set(tr.Header(), "my-trace-id-123")
	resp2, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp2.Body.Close()
	require.Equal(t, "my-trace-id-123", resp2.Header.Get(tr.Header()))

	// 非法入站（控制字符/超长）→ 重新生成
	bad, _ := http.NewRequest(http.MethodGet, ts.URL+"/healthz", nil)
	bad.Header.Set(tr.Header(), strings.Repeat("x", 100))
	resp3, err := http.DefaultClient.Do(bad)
	require.NoError(t, err)
	defer resp3.Body.Close()
	require.Len(t, resp3.Header.Get(tr.Header()), 32)
}

func TestRateLimitMiddleware(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	// 真实 httptest 服务的对端是本机回环地址，按 127.0.0.1 维度拒绝
	limited := rateLimitMiddleware(ok, &fakeLimiter{deny: map[string]bool{"127.0.0.1": true}})
	ts := httptest.NewServer(limited)
	t.Cleanup(ts.Close)

	resp, err := http.Get(ts.URL + "/v1/ns/service/list")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
	require.Equal(t, "1", resp.Header.Get("Retry-After"))

	// 豁免路径：/raft/* 与 /healthz 不受限
	for _, path := range []string{"/raft/vote", "/healthz"} {
		respE, err := http.Get(ts.URL + path)
		require.NoError(t, err)
		_ = respE.Body.Close()
		require.Equal(t, http.StatusOK, respE.StatusCode, "path %s must be exempt", path)
	}
}

// ---------- M5：命名空间 / 订阅 / 导入导出 / 控制台静态（design-m5） ----------

// fakeSubs 订阅查询端点测试替身。
type fakeSubs struct{ data map[string]any }

func (f *fakeSubs) SubscriptionsSnapshot() any { return f.data }

// newM5Server 带 nssvc/订阅/控制台的装配。
func newM5Server(t *testing.T, subs SubscriptionsViewer, console fs.FS) (*httptest.Server, *nssvc.Service, *configsvc.Service) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	hb := config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour}
	svc := naming.New(hb, nil, log)
	svc.BindConsensus(&fakeCons{sm: svc})
	cfgSvc := configsvc.New(log)
	cfgSvc.BindConsensus(&fakeCons{sm: cfgSvc})
	nsSvc := nssvc.New(log)
	nsSvc.BindConsensus(&fakeCons{sm: nsSvc})
	ts := httptest.NewServer(New(Options{
		Naming: svc, Config: cfgSvc, NS: nsSvc, NodeID: "solo",
		Subscriptions: subs, ConsoleFS: console, Logger: log,
	}))
	t.Cleanup(ts.Close)
	return ts, nsSvc, cfgSvc
}

func TestNamespaceEndpoints(t *testing.T) {
	ts, _, _ := newM5Server(t, nil, nil)

	// 创建 → 列表含新命名空间与隐式 public
	resp, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/namespace",
		map[string]any{"namespace": "prod", "name": "生产", "description": "d1"})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/namespace/list", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var lr struct {
		Count int `json:"count"`
		Items []struct {
			Namespace string `json:"namespace"`
			Implicit  bool   `json:"implicit"`
		} `json:"items"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &lr))
	require.Equal(t, 2, lr.Count)
	require.Equal(t, "public", lr.Items[0].Namespace)
	require.True(t, lr.Items[0].Implicit)
	require.Equal(t, "prod", lr.Items[1].Namespace)

	// public 不可创建/删除；未知 namespace 删除 404
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/namespace", map[string]any{"namespace": "public"})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/namespace?namespace=public", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	resp, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/namespace?namespace=no-such", nil)
	require.Equal(t, http.StatusNotFound, resp.StatusCode)

	// 引用守卫：有配置时拒绝删除
	_, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config",
		map[string]any{"namespace": "prod", "dataId": "a.yaml", "content": "x"})
	resp, raw = doJSON(t, http.MethodDelete, ts.URL+"/v1/namespace?namespace=prod", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	require.Contains(t, raw, "configs")

	// 清空配置后可删除
	_, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/cs/config?namespace=prod&dataId=a.yaml", nil)
	resp, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/namespace?namespace=prod", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func TestSubscriptionsEndpoint(t *testing.T) {
	ts, _, _ := newM5Server(t, &fakeSubs{data: map[string]any{
		"configCount": 1, "serviceCount": 0,
		"configs":  []map[string]any{{"namespace": "public", "group": "G", "dataId": "d", "clients": []map[string]any{{"id": "c1", "remoteIP": "1.2.3.4"}}}},
		"services": []map[string]any{},
	}}, nil)

	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/operator/subscriptions", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, raw, `"configCount":1`)
	require.Contains(t, raw, "1.2.3.4")
}

func TestConfigExportImport(t *testing.T) {
	ts, _, _ := newM5Server(t, nil, nil)
	pub := func(dataID, content string) {
		_, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config",
			map[string]any{"dataId": dataID, "content": content})
	}
	pub("a.yaml", "v1")
	pub("b.yaml", "v2")

	// 导出：缺 namespace 400；正常导出为 attachment JSON
	resp, _ := doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config/export", nil)
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config/export?namespace=public", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, resp.Header.Get("Content-Disposition"), "attachment")
	require.Contains(t, raw, "a.yaml")
	require.Contains(t, raw, "b.yaml")

	// 删一条后导入：恢复 + 同 digest 跳过
	_, _ = doJSON(t, http.MethodDelete, ts.URL+"/v1/cs/config?dataId=b.yaml", nil)
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config/import", json.RawMessage(raw))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	_, got := doJSON(t, http.MethodGet, ts.URL+"/v1/cs/config?dataId=b.yaml", nil)
	require.Contains(t, got, "v2")
	resp, raw2 := doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config/import", json.RawMessage(raw))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, raw2, `"skipped":2`)

	// 上限与空 items
	resp, _ = doJSON(t, http.MethodPost, ts.URL+"/v1/cs/config/import", map[string]any{"items": []any{}})
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
}

func TestConsoleStatic(t *testing.T) {
	console := fstest.MapFS{
		"index.html":    &fstest.MapFile{Data: []byte("<html>console</html>")},
		"assets/app.js": &fstest.MapFile{Data: []byte("console.js")},
	}
	ts, _, _ := newM5Server(t, nil, console)

	// 根路径与 SPA 前端路由回退都返回 index.html
	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, raw, "console")
	resp, raw = doJSON(t, http.MethodGet, ts.URL+"/services", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, raw, "console")
	// 静态资源命中直接返回
	resp, raw = doJSON(t, http.MethodGet, ts.URL+"/assets/app.js", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, raw, "console.js")
}

// ---------- M4：metrics 与线性一致读（design-m4 §3/§4） ----------

// fakeReader 可编程 LinearizableReader：fail=true 模拟非 Leader（确认失败）。
type fakeReader struct {
	fail  bool
	index uint64
}

func (f *fakeReader) ReadIndex(context.Context) (uint64, error) {
	if f.fail {
		return 0, errors.New("no leader")
	}
	return f.index, nil
}

func (f *fakeReader) WaitApplied(context.Context, uint64) error { return nil }

func newM4Server(t *testing.T, reader consensus.LinearizableReader, m *metrics.Registry) *httptest.Server {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	hb := config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour}
	svc := naming.New(hb, nil, log)
	svc.BindConsensus(&fakeCons{sm: svc})
	cfgSvc := configsvc.New(log)
	cfgSvc.BindConsensus(&fakeCons{sm: cfgSvc})
	ts := httptest.NewServer(New(Options{
		Naming: svc, Config: cfgSvc, NodeID: "solo",
		Reader: reader, Metrics: m, Logger: log,
	}))
	t.Cleanup(ts.Close)
	return ts
}

// TestMetricsEndpoint /metrics 输出文本格式；请求计数生效且抓取自身不计入。
func TestMetricsEndpoint(t *testing.T) {
	m := metrics.New()
	ts := newM4Server(t, nil, m)

	resp, _ := doJSON(t, http.MethodGet, ts.URL+"/healthz", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/metrics", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/plain; version=0.0.4; charset=utf-8", resp.Header.Get("Content-Type"))
	require.Contains(t, raw, "# TYPE mini_nacos_http_requests_total counter")
	require.Contains(t, raw, `mini_nacos_http_requests_total{code="200",method="GET",path="/healthz"} 1`)
	require.NotContains(t, raw, `path="/metrics"`, "scrape itself must not be counted")
}

// TestLinearizeRead_Header 业务 GET 经 ReadIndex 标注一致性级别；确认失败诚实降级 local。
func TestLinearizeRead_Header(t *testing.T) {
	ts := newM4Server(t, &fakeReader{index: 3}, nil)
	resp, _ := doJSON(t, http.MethodGet, ts.URL+"/v1/ns/service/list", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "linearizable", resp.Header.Get(readHeader))

	tsFail := newM4Server(t, &fakeReader{fail: true}, nil)
	resp, _ = doJSON(t, http.MethodGet, tsFail.URL+"/v1/ns/service/list", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "local", resp.Header.Get(readHeader))

	// 未接线（Reader=nil）：不加头，行为与 M3 一致
	tsPlain := newM4Server(t, nil, nil)
	resp, _ = doJSON(t, http.MethodGet, tsPlain.URL+"/v1/ns/service/list", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Empty(t, resp.Header.Get(readHeader))
}
