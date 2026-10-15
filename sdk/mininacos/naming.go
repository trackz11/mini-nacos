package mininacos

import (
	"context"
	"errors"
	"sync"
	"time"
)

// instancePayload 注册/心跳请求体，与服务端 instanceRequest 同形（§7）。
type instancePayload struct {
	Namespace   string            `json:"namespace"`
	ServiceName string            `json:"serviceName"`
	IP          string            `json:"ip"`
	Port        int               `json:"port"`
	Weight      float64           `json:"weight"`
	Metadata    map[string]string `json:"metadata"`
}

type registerOpts struct {
	weight   float64
	metadata map[string]string
}

// RegisterOption 定制注册参数。
type RegisterOption func(*registerOpts)

// WithWeight 设置实例权重（<=0 时由服务端取缺省 1.0）。
func WithWeight(w float64) RegisterOption {
	return func(o *registerOpts) { o.weight = w }
}

// WithMetadata 设置实例元数据（内部拷贝，调用后修改原 map 无影响）。
func WithMetadata(m map[string]string) RegisterOption {
	return func(o *registerOpts) {
		o.metadata = make(map[string]string, len(m))
		for k, v := range m {
			o.metadata[k] = v
		}
	}
}

// beatKey 唯一确定一个已注册实例及其心跳循环。
type beatKey struct {
	namespace, service, ip string
	port                   int
}

// beatLoop 一个实例的心跳协程控制块。
type beatLoop struct {
	stop chan struct{}
	once sync.Once
}

// Naming 服务注册、自动心跳与订阅。
type Naming struct {
	c *Client

	mu    sync.Mutex
	beats map[beatKey]*beatLoop
}

// Register 注册实例并启动自动心跳（周期见 WithHeartbeatInterval，默认 5s）；
// Beat 收 404 自动重新注册；同实例重复注册会先停旧心跳。
func (n *Naming) Register(ctx context.Context, serviceName, ip string, port int, opts ...RegisterOption) error {
	var o registerOpts
	for _, opt := range opts {
		opt(&o)
	}
	p := instancePayload{
		Namespace:   n.c.opts.namespace,
		ServiceName: serviceName,
		IP:          ip,
		Port:        port,
		Weight:      o.weight,
		Metadata:    o.metadata,
	}
	key := beatKey{p.Namespace, p.ServiceName, p.IP, p.Port}
	n.stopBeat(key)
	if err := n.c.postJSON(ctx, "/v1/ns/instance", p); err != nil {
		return err
	}
	n.startBeat(p)
	return nil
}

// Deregister 注销实例并停止对应心跳。
func (n *Naming) Deregister(ctx context.Context, serviceName, ip string, port int) error {
	key := beatKey{n.c.opts.namespace, serviceName, ip, port}
	n.stopBeat(key)
	p := instancePayload{Namespace: key.namespace, ServiceName: key.service, IP: key.ip, Port: key.port}
	return n.c.deleteJSON(ctx, "/v1/ns/instance", p)
}

// Subscribe 订阅服务实例列表：经会话层推送，返回的 Picker 立即可用
// （首个推送到达前实例列表为空）；onChanged 可为 nil。
// 订阅与 Client 生命周期绑定，随 Client.Close 一并结束。
func (n *Naming) Subscribe(ctx context.Context, serviceName string, onChanged func([]Instance)) (*Picker, error) {
	p := newPicker(n.c.opts.picker)
	err := n.c.sess.SubscribeService(n.c.opts.namespace, serviceName, func(insts []Instance) {
		p.replace(insts)
		if onChanged != nil {
			onChanged(insts)
		}
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

// startBeat 启动心跳协程：周期 PUT /v1/ns/beat，404 时自动重注册（§7.5 语义）。
func (n *Naming) startBeat(p instancePayload) {
	key := beatKey{p.Namespace, p.ServiceName, p.IP, p.Port}
	loop := &beatLoop{stop: make(chan struct{})}
	n.mu.Lock()
	n.beats[key] = loop
	n.mu.Unlock()

	go func() {
		ticker := time.NewTicker(n.c.opts.heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-loop.stop:
				return
			case <-ticker.C:
				err := n.c.putJSON(context.Background(), "/v1/ns/beat", p)
				if errors.Is(err, ErrNotFound) {
					// 服务端实例已丢（重启/淘汰）：重新注册并继续心跳
					_ = n.c.postJSON(context.Background(), "/v1/ns/instance", p)
				}
			}
		}
	}()
}

// stopBeat 停止并摘除指定实例的心跳；不存在则为空操作。
func (n *Naming) stopBeat(key beatKey) {
	n.mu.Lock()
	loop := n.beats[key]
	delete(n.beats, key)
	n.mu.Unlock()
	if loop != nil {
		loop.once.Do(func() { close(loop.stop) })
	}
}

// stopAllHeartbeats 停止全部心跳但保留 beats 表项（Close 时调用）：
// 注销清单由随后的 deregisterAll 从表中快照——若先清表再注销，
// Close 将一个实例也注销不掉（Java SDK design-m9 §11 修正的同源缺陷）。
func (n *Naming) stopAllHeartbeats() {
	n.mu.Lock()
	loops := make([]*beatLoop, 0, len(n.beats))
	for _, l := range n.beats {
		loops = append(loops, l)
	}
	n.mu.Unlock()
	for _, l := range loops {
		l.once.Do(func() { close(l.stop) })
	}
}

// deregisterAll 尽力注销全部已注册实例（不做错误处理）。
func (n *Naming) deregisterAll(ctx context.Context) {
	n.mu.Lock()
	keys := make([]beatKey, 0, len(n.beats))
	for k := range n.beats {
		keys = append(keys, k)
	}
	n.beats = make(map[beatKey]*beatLoop)
	n.mu.Unlock()
	for _, k := range keys {
		p := instancePayload{Namespace: k.namespace, ServiceName: k.service, IP: k.ip, Port: k.port}
		_ = n.c.deleteJSON(ctx, "/v1/ns/instance", p)
	}
}
