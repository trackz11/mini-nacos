package metrics

import (
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRegistry_RenderStableOrder(t *testing.T) {
	r := New()
	r.Add("mini_nacos_http_requests_total", 1, map[string]string{"code": "200", "path": "/v1/cs/config"})
	r.Add("mini_nacos_http_requests_total", 2, map[string]string{"code": "500", "path": "/v1/cs/config"})
	r.Add("mini_nacos_http_requests_total", 1, map[string]string{"code": "200", "method": "GET", "path": "/x"})
	r.Set("mini_nacos_ws_connections", 3, nil)

	out := r.Render()
	require.Contains(t, out, `# TYPE mini_nacos_http_requests_total counter`)
	require.Contains(t, out, `mini_nacos_http_requests_total{code="200",path="/v1/cs/config"} 1`)
	require.Contains(t, out, `mini_nacos_http_requests_total{code="500",path="/v1/cs/config"} 2`)
	require.Contains(t, out, `mini_nacos_http_requests_total{code="200",method="GET",path="/x"} 1`)
	require.Contains(t, out, `mini_nacos_ws_connections 3`)

	// family 名排序：http_requests 在 ws_connections 之前（字典序）
	require.Less(t, strings.Index(out, "mini_nacos_http_requests_total"), strings.Index(out, "mini_nacos_ws_connections"))
}

func TestRegistry_AddAccumulates(t *testing.T) {
	r := New()
	r.Add("c_total", 1, nil)
	r.Add("c_total", 2.5, nil)
	require.Contains(t, r.Render(), "c_total 3.5")
}

func TestRegistry_Handler(t *testing.T) {
	Default.Add("mini_nacos_test_scratch_total", 1, nil) // Default 上登记，验证 Handler 输出
	rec := httptest.NewRecorder()
	Default.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	require.Equal(t, 200, rec.Code)
	require.Equal(t, "text/plain; version=0.0.4; charset=utf-8", rec.Header().Get("Content-Type"))
	require.Contains(t, rec.Body.String(), "mini_nacos_test_scratch_total 1")
}

func TestLabelSigEscapesQuotes(t *testing.T) {
	r := New()
	r.Add("q_total", 1, map[string]string{"path": "a\"b"})
	want := fmt.Sprintf("q_total{path=%s} 1", strconv.Quote("a\"b"))
	require.Contains(t, r.Render(), want)
}
