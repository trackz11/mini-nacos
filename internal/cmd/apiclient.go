package cmd

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/spf13/cobra"
)

// apiClient 是 CLI 侧对 REST 的薄封装：--server flag 的消费者。
type apiClient struct {
	base string
	hc   *http.Client
}

func newAPIClient(cmd *cobra.Command) *apiClient {
	server, _ := cmd.Root().PersistentFlags().GetString("server")
	return &apiClient{
		base: "http://" + server,
		hc:   &http.Client{Timeout: 5 * time.Second},
	}
}

// doJSON 发送请求并解码响应；非 2xx 返回携带状态码与 message 的错误。
func (c *apiClient) doJSON(method, path string, body any, out any) error {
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

func (c *apiClient) get(path string, query url.Values, out any) error {
	if query != nil {
		path += "?" + query.Encode()
	}
	return c.doJSON(http.MethodGet, path, nil, out)
}
