package mininacos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// ErrNotFound 服务端返回 404（实例或配置不存在）。
var ErrNotFound = errors.New("not found")

// statusError 非 2xx 响应。
type statusError struct {
	status int
	method string
	path   string
	body   string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("mininacos: http %d %s %s: %s", e.status, e.method, e.path, e.body)
}

// respBodyLimit 响应体读取上限，防异常服务端撑爆内存。
const respBodyLimit = 1 << 20

// do 统一 HTTP 请求：编码请求体、按地址轮换容错重试、检查状态码（404 → ErrNotFound）、解码响应。
// 仅网络层错误或 503（no leader）换下一地址重试；404 等业务错误绝不重试。
func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var payload []byte
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = b
	}

	attempts := 1
	if c.pick.Len() > 1 {
		attempts = 2
	}
	for i := 0; ; i++ {
		err := c.doOnce(ctx, method, path, payload, out)
		if err == nil || i+1 >= attempts || !failoverable(err) {
			return err
		}
		c.pick.Rotate() // 换下一个地址重试
	}
}

// scheme HTTP 基址协议；WithTLSClient 时为 https（M7）。
func (c *Client) scheme() string {
	if c.opts.tlsCfg != nil {
		return "https"
	}
	return "http"
}

// doOnce 向当前地址发一次请求。
func (c *Client) doOnce(ctx context.Context, method, path string, payload []byte, out any) error {
	var rd io.Reader
	if payload != nil {
		rd = bytes.NewReader(payload) // body 不可重复读，每次尝试重建 reader
	}
	req, err := http.NewRequestWithContext(ctx, method, c.scheme()+"://"+c.pick.Current()+path, rd)
	if err != nil {
		return err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.opts.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.opts.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, respBodyLimit))
	if err != nil {
		return err
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return fmt.Errorf("%w: %s %s", ErrNotFound, method, path)
	case resp.StatusCode < 200 || resp.StatusCode > 299:
		return &statusError{status: resp.StatusCode, method: method, path: path, body: string(data)}
	}
	if out != nil && len(data) > 0 {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("mininacos: decode %s %s: %w", method, path, err)
		}
	}
	return nil
}

// failoverable 该错误值得换下一地址重试：网络层错误（*url.Error）或 503（no leader）。
func failoverable(err error) bool {
	var ue *url.Error
	if errors.As(err, &ue) {
		return true
	}
	var se *statusError
	return errors.As(err, &se) && se.status == http.StatusServiceUnavailable
}

func (c *Client) postJSON(ctx context.Context, path string, body any) error {
	return c.do(ctx, http.MethodPost, path, body, nil)
}

func (c *Client) putJSON(ctx context.Context, path string, body any) error {
	return c.do(ctx, http.MethodPut, path, body, nil)
}

func (c *Client) deleteJSON(ctx context.Context, path string, body any) error {
	return c.do(ctx, http.MethodDelete, path, body, nil)
}

func (c *Client) getJSON(ctx context.Context, path string, out any) error {
	return c.do(ctx, http.MethodGet, path, nil, out)
}
