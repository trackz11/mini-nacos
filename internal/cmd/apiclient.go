package cmd

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/spf13/cobra"
)

// apiClient 是 CLI 侧对 REST 的薄封装：--server/--token/--tls flag 的消费者。
type apiClient struct {
	base   string
	token  string
	hc     *http.Client
	tlsErr error // --tls 配置错误在此延迟暴露（构造处拿不到 error 返回位）
}

func newAPIClient(cmd *cobra.Command) *apiClient {
	server, _ := cmd.Root().PersistentFlags().GetString("server")
	token, _ := cmd.Root().PersistentFlags().GetString("token")
	if token == "" {
		token = os.Getenv("MININACOS_TOKEN") // 与 flag 等价的 env 入口
	}
	c := &apiClient{
		base:  "http://" + server,
		token: token,
		hc:    &http.Client{Timeout: 5 * time.Second},
	}
	// --tls：切 https 并以 --tls-ca 做证书校验（强制提供 CA，不提供跳过校验的开关）
	if useTLS, _ := cmd.Root().PersistentFlags().GetBool("tls"); useTLS {
		caFile, _ := cmd.Root().PersistentFlags().GetString("tls-ca")
		pool, err := loadCAPool(caFile)
		if err != nil {
			c.tlsErr = err
			return c
		}
		c.base = "https://" + server
		c.hc = &http.Client{Timeout: 5 * time.Second,
			Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}}}
	}
	return c
}

// loadCAPool 读取 CA PEM；缺省路径视为使用错误（CLI 层强制可验证信任）。
func loadCAPool(caFile string) (*x509.CertPool, error) {
	if caFile == "" {
		return nil, fmt.Errorf("--tls requires --tls-ca (server --tls dev writes {data-dir}/dev-cert.pem)")
	}
	raw, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read --tls-ca: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(raw) {
		return nil, fmt.Errorf("--tls-ca: no valid certificate found in %s", caFile)
	}
	return pool, nil
}

// doJSONWithHeaders 发送请求并解码响应；自动注入 --token 的 Bearer 头；
// 非 2xx 返回携带状态码与 message 的错误。
func (c *apiClient) doJSONWithHeaders(method, path string, body, out any, extra map[string]string) error {
	if c.tlsErr != nil {
		return c.tlsErr // --tls 配置错误延迟到首个请求暴露
	}
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.base+path, rd)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	for k, v := range extra {
		req.Header.Set(k, v)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		var e struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(raw, &e)
		if e.Message == "" {
			e.Message = string(raw)
		}
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, e.Message)
	}
	if out != nil {
		return json.Unmarshal(raw, out)
	}
	return nil
}

// doJSON 兼容旧调用（无额外头）。
func (c *apiClient) doJSON(method, path string, body any, out any) error {
	return c.doJSONWithHeaders(method, path, body, out, nil)
}

func (c *apiClient) get(path string, query url.Values, out any) error {
	if query != nil {
		path += "?" + query.Encode()
	}
	return c.doJSON(http.MethodGet, path, nil, out)
}

// getRaw GET 并返回原始响应体。
func (c *apiClient) getRaw(path string) ([]byte, error) {
	if c.tlsErr != nil {
		return nil, c.tlsErr
	}
	req, err := http.NewRequest(http.MethodGet, c.base+path, nil)
	if err != nil {
		return nil, err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, raw)
	}
	return raw, nil
}
