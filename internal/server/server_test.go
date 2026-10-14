package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zelinw/mini-nacos/internal/config"
	"github.com/zelinw/mini-nacos/internal/consensus"
	"github.com/zelinw/mini-nacos/internal/naming"
)

// fakeCons 提交即应用，模拟 standalone 的服务态路径。
type fakeCons struct{ sm consensus.StateMachine }

func (f *fakeCons) Propose(_ context.Context, cmd consensus.Command) error { return f.sm.Apply(cmd) }
func (f *fakeCons) LeaderAddr() string                                     { return "fake" }
func (f *fakeCons) Close() error                                           { return nil }

func newTestServer(t *testing.T) (*httptest.Server, *naming.Service) {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	hb := config.HeartbeatConfig{LeaseTTL: time.Hour, EvictAfter: time.Hour, CheckEvery: time.Hour}
	svc := naming.New(hb, nil, log)
	svc.BindConsensus(&fakeCons{sm: svc})
	ts := httptest.NewServer(WithMiddleware(New(svc, "solo", log), log))
	t.Cleanup(ts.Close)
	return ts, svc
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
	ts, _ := newTestServer(t)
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
	ts, svc := newTestServer(t)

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
	ts, _ := newTestServer(t)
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
