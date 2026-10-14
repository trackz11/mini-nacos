package mininacos

import (
	"context"
	"net/url"
)

// Config 一条配置，与服务端 GET /v1/cs/config 响应同形。
type Config struct {
	Namespace string `json:"namespace"`
	Group     string `json:"group"`
	DataID    string `json:"dataId"`
	Content   string `json:"content"`
	Digest    string `json:"digest"`
	Format    string `json:"format"`
}

// ConfigAPI 配置中心 API：单次拉取与监听热更新。
type ConfigAPI struct {
	c *Client
}

// Get 走 HTTP 单次拉取配置；namespace/group 传空时用缺省值
// （客户端缺省 namespace / DEFAULT_GROUP）。
func (a *ConfigAPI) Get(ctx context.Context, namespace, group, dataID string) (Config, error) {
	if namespace == "" {
		namespace = a.c.opts.namespace
	}
	if group == "" {
		group = "DEFAULT_GROUP"
	}
	q := url.Values{}
	q.Set("namespace", namespace)
	q.Set("group", group)
	q.Set("dataId", dataID)
	var cfg Config
	if err := a.c.getJSON(ctx, "/v1/cs/config?"+q.Encode(), &cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Listen 经会话层监听配置变更；onChange 在内容真实变化（digest 不同）时触发。
// 同一 dataId 重复 Listen：替换回调并重放订阅帧。
func (a *ConfigAPI) Listen(namespace, group, dataID string, onChange func(ContentEvent)) error {
	if namespace == "" {
		namespace = a.c.opts.namespace
	}
	return a.c.sess.SubscribeConfig(namespace, group, dataID, "", onChange)
}

// Unlisten 取消监听。
func (a *ConfigAPI) Unlisten(namespace, group, dataID string) error {
	if namespace == "" {
		namespace = a.c.opts.namespace
	}
	return a.c.sess.UnsubscribeConfig(namespace, group, dataID)
}
