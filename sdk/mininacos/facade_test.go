package mininacos

// 门面测试：每个用例独立起假服务端并 Init，t.Cleanup 里先 Close 门面再关
// 服务端——包级单例不跨用例复用，避免注册表/监听互相污染。用例间不并行。

import (
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/sdk/session"
)

// fakeFacadeServer 门面测试用最小服务端：多坐标配置（REST GET 返回当前值，
// 未发布 404；WS config.subscribe 订阅即推当前值）与服务实例推送（service.push）。
type fakeFacadeServer struct {
	mu      sync.Mutex
	configs map[coordKey]string           // 归一化坐标 → 内容
	gets    map[coordKey]int              // 每坐标 HTTP 拉取计数（断言"只拉一次/纯内存"）
	insts   map[string][]session.Instance // 服务名 → 实例列表
	conns   []*websocket.Conn
	writeMu sync.Mutex // 同一 conn 不允许并发写
}

func newFakeFacadeServer() *fakeFacadeServer {
	return &fakeFacadeServer{
		configs: map[coordKey]string{},
		gets:    map[coordKey]int{},
		insts:   map[string][]session.Instance{},
	}
}

func (f *fakeFacadeServer) mux() *http.ServeMux {
	up := websocket.Upgrader{}
	mux := http.NewServeMux()

	mux.HandleFunc("GET /ws", func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		f.mu.Lock()
		f.conns = append(f.conns, c)
		f.mu.Unlock()
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			var frame struct {
				Type string          `json:"type"`
				Data json.RawMessage `json:"data"`
			}
			if json.Unmarshal(data, &frame) != nil {
				continue
			}
			switch frame.Type {
			case "config.subscribe": // 订阅即推当前内容（已发布才有）
				var d struct {
					Namespace string `json:"namespace"`
					Group     string `json:"group"`
					DataID    string `json:"dataId"`
				}
				if json.Unmarshal(frame.Data, &d) == nil {
					f.pushConfigTo(c, coordKey{d.Namespace, d.Group, d.DataID})
				}
			case "service.subscribe":
				var d struct {
					ServiceName string `json:"serviceName"`
				}
				if json.Unmarshal(frame.Data, &d) == nil {
					f.pushServiceTo(c, d.ServiceName)
				}
			}
		}
	})

	mux.HandleFunc("GET /v1/cs/config", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		key := coordKey{q.Get("namespace"), q.Get("group"), q.Get("dataId")}
		f.mu.Lock()
		f.gets[key]++
		content, ok := f.configs[key]
		f.mu.Unlock()
		if !ok { // 未发布：404（与真实服务端一致）
			http.Error(w, `{"code":404,"message":"config not found"}`, http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Config{
			Namespace: key.namespace, Group: key.group, DataID: key.dataID,
			Content: content, Digest: digestOf(content), Format: "text",
		})
	})
	return mux
}

// pushConfigTo 向单条连接推指定坐标的当前内容；未发布的坐标不推。
func (f *fakeFacadeServer) pushConfigTo(c *websocket.Conn, key coordKey) {
	f.mu.Lock()
	content, ok := f.configs[key]
	f.mu.Unlock()
	if !ok {
		return
	}
	f.send(c, map[string]any{
		"type": "config.push",
		"seq":  0,
		"data": map[string]any{
			"namespace": key.namespace, "group": key.group, "dataId": key.dataID,
			"digest": digestOf(content), "content": content,
		},
	})
}

// pushServiceTo 向单条连接推指定服务的当前实例列表。
func (f *fakeFacadeServer) pushServiceTo(c *websocket.Conn, name string) {
	f.mu.Lock()
	insts := f.insts[name]
	f.mu.Unlock()
	f.send(c, map[string]any{
		"type": "service.push",
		"seq":  0,
		"data": map[string]any{
			"namespace": "public", "serviceName": name, "instances": insts,
		},
	})
}

// send 序列化并向单条连接写一帧。
func (f *fakeFacadeServer) send(c *websocket.Conn, frame any) {
	data, err := json.Marshal(frame)
	if err != nil {
		return
	}
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	_ = c.WriteMessage(websocket.TextMessage, data)
}

// publish 更新配置内容并向全部连接广播推送。
func (f *fakeFacadeServer) publish(namespace, group, dataID, content string) {
	key := coordKey{namespace, group, dataID}
	f.mu.Lock()
	f.configs[key] = content
	conns := append([]*websocket.Conn(nil), f.conns...)
	f.mu.Unlock()
	for _, c := range conns {
		f.pushConfigTo(c, key)
	}
}

// setService 更新服务实例列表并向全部连接广播推送（nil = 推空列表）。
func (f *fakeFacadeServer) setService(name string, insts []session.Instance) {
	f.mu.Lock()
	f.insts[name] = insts
	conns := append([]*websocket.Conn(nil), f.conns...)
	f.mu.Unlock()
	for _, c := range conns {
		f.pushServiceTo(c, name)
	}
}

// getCount 返回指定坐标的 HTTP 拉取计数。
func (f *fakeFacadeServer) getCount(key coordKey) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gets[key]
}

// startFacade 起假服务端并 Init 门面；返回 Client 地址形态。Cleanup 顺序
// （LIFO）：先 Close 门面、再关服务端。返回的地址可在用例内重复 Init。
func startFacade(t *testing.T, fake *fakeFacadeServer) string {
	t.Helper()
	srv := httptest.NewServer(fake.mux())
	t.Cleanup(srv.Close)
	addr := httpHost(srv)
	require.NoError(t, Init(addr))
	t.Cleanup(Close)
	return addr
}

// appCfg 演示用业务配置对象（值语义，整体替换）。
type appCfg struct {
	Replicas int    `json:"replicas"`
	Mode     string `json:"mode"`
}

func decodeAppCfg(s string) (appCfg, error) {
	var c appCfg
	err := json.Unmarshal([]byte(s), &c)
	return c, err
}

// TestFacade_InitGetHotUpdate 预置配置立即有值；推送后等 Get 变新值；
// 全程纯内存替换，HTTP 拉取计数不增。
func TestFacade_InitGetHotUpdate(t *testing.T) {
	key := coordKey{"public", "DEFAULT_GROUP", "app.yaml"}
	fake := newFakeFacadeServer()
	fake.configs[key] = "v1"
	startFacade(t, fake)

	require.Equal(t, "v1", Get("app.yaml"), "预置配置应经 HTTP 初值立即可读")

	fake.publish("public", "DEFAULT_GROUP", "app.yaml", "v2")
	eventually(t, func() bool { return Get("app.yaml") == "v2" })

	require.Equal(t, 1, fake.getCount(key), "推送后应纯内存替换，HTTP 拉取计数不增")
}

// TestFacade_ConcurrentGet 高并发读全部走无锁路径（atomic 单例指针 + sync.Map +
// Holder atomic 读），值正确、不触发额外拉取；-race 下验证无数据竞争
// （回归：单例读曾是互斥锁，会把全部 Get 串行化）。
func TestFacade_ConcurrentGet(t *testing.T) {
	key := coordKey{"public", "DEFAULT_GROUP", "app.yaml"}
	fake := newFakeFacadeServer()
	fake.configs[key] = "v1"
	startFacade(t, fake)

	require.Equal(t, "v1", Get("app.yaml")) // 首次访问建注册表条目

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if got := GetConfig("public", "DEFAULT_GROUP", "app.yaml"); got != "v1" {
					t.Errorf("concurrent read got %q, want %q", got, "v1")
					return
				}
			}
		}()
	}
	wg.Wait()
	require.Equal(t, 1, fake.getCount(key), "并发读不应触发任何额外 HTTP")
}

// TestFacade_ConfigCoordinates 坐标独立（不同 group 不串）+ 归一化
// （Get("x") 与 GetConfig("public","DEFAULT_GROUP","x") 同一条目，HTTP 只拉一次）。
func TestFacade_ConfigCoordinates(t *testing.T) {
	def := coordKey{"public", "DEFAULT_GROUP", "x"}
	pay := coordKey{"public", "PAY", "x"}
	fake := newFakeFacadeServer()
	fake.configs[def] = "shared"
	fake.configs[pay] = "pay-value"
	startFacade(t, fake)

	require.Equal(t, "shared", Get("x"))
	require.Equal(t, "shared", GetConfig("public", "DEFAULT_GROUP", "x"), "归一化后应命中同一条目")
	require.Equal(t, 1, fake.getCount(def), "同一条目只 HTTP 拉一次")

	require.Equal(t, "pay-value", GetConfig("public", "PAY", "x"), "不同 group 不串")
	require.Equal(t, "pay-value", Group("public", "PAY").Get("x"), "分组门面同注册表")
	require.Equal(t, "pay-value", Group("", "PAY").Get("x"), "空 ns 归一化到 Init 配置")
	require.Equal(t, 1, fake.getCount(pay), "分组门面不应触发额外拉取")

	h, err := Group("public", "PAY").Holder("x")
	require.NoError(t, err)
	require.True(t, h.Loaded())
	require.Equal(t, "pay-value", h.Get())
}

// TestFacade_UnpublishedThenPublish 未发布返回空串不报错；发布推送后变有值。
func TestFacade_UnpublishedThenPublish(t *testing.T) {
	fake := newFakeFacadeServer()
	startFacade(t, fake)

	require.Equal(t, "", Get("late.yaml"), "未发布应返回空串（HTTP 404 记日志不视为错误）")

	fake.publish("public", "DEFAULT_GROUP", "late.yaml", "born")
	eventually(t, func() bool { return Get("late.yaml") == "born" })
}

// TestFacade_LoadAndListen 未加载走 GetOrDefault；推送解码成功替换、
// 解码失败保留旧值；Loaded 反映加载状态。
func TestFacade_LoadAndListen(t *testing.T) {
	fake := newFakeFacadeServer()
	startFacade(t, fake)

	h, err := LoadAndListen("conf.json", decodeAppCfg)
	require.NoError(t, err)
	require.False(t, h.Loaded(), "未发布时 Holder 未加载")
	require.Equal(t, appCfg{Replicas: 3}, h.GetOrDefault(appCfg{Replicas: 3}), "未加载应走默认值")

	fake.publish("public", "DEFAULT_GROUP", "conf.json", `{"replicas":1,"mode":"a"}`)
	eventually(t, func() bool { return h.Loaded() && h.Get().Replicas == 1 })

	// 坏配置推送：解码失败保留旧值（不清空线上配置）
	fake.publish("public", "DEFAULT_GROUP", "conf.json", `{bad json`)
	assertStable(t, 300*time.Millisecond, func() bool {
		return h.Get().Replicas == 1
	}, "decode 失败应保留旧值")

	fake.publish("public", "DEFAULT_GROUP", "conf.json", `{"replicas":2,"mode":"b"}`)
	eventually(t, func() bool { return h.Get().Replicas == 2 && h.Get().Mode == "b" })
}

// TestFacade_Services 注册实例推送 → Instances/Pick 命中；推空 → 清空/未命中。
func TestFacade_Services(t *testing.T) {
	fake := newFakeFacadeServer()
	startFacade(t, fake)

	svc := "order-svc"
	d := Services()
	require.Empty(t, d.Instances(svc), "首批推送前为空")
	_, ok := d.Pick(svc)
	require.False(t, ok)

	fake.setService(svc, []session.Instance{
		{IP: "10.0.0.1", Port: 8001, Weight: 1, Healthy: true},
	})
	eventually(t, func() bool { return len(d.Instances(svc)) == 1 })

	snap := d.Instances(svc)
	require.Equal(t, "10.0.0.1", snap[0].IP)
	snap[0].IP = "mutated"
	require.Equal(t, "10.0.0.1", d.Instances(svc)[0].IP, "Instances 应返回拷贝")

	got, ok := d.Pick(svc)
	require.True(t, ok)
	require.Equal(t, "10.0.0.1", got.IP)

	fake.setService(svc, nil) // 推空列表
	eventually(t, func() bool { return len(d.Instances(svc)) == 0 })
	_, ok = d.Pick(svc)
	require.False(t, ok, "推空后 Pick 应未命中")
}

// TestFacade_InitCloseLifecycle Init 失败可重试；重复 Init 报错；Close 幂等；
// Close 后可再 Init 且注册表已清空（同坐标重新走 HTTP load）。
func TestFacade_InitCloseLifecycle(t *testing.T) {
	// 先验证 Init 失败（地址不可达）：错误原样返回、不留下单例、允许重试
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadAddr := l.Addr().String()
	require.NoError(t, l.Close())
	require.Error(t, Init(deadAddr))
	require.Nil(t, FacadeClient(), "Init 失败不应留下半初始化单例")

	// 正常 Init；重复 Init 报错
	fake := newFakeFacadeServer()
	key := coordKey{"public", "DEFAULT_GROUP", "app.yaml"}
	fake.configs[key] = "v1"
	addr := startFacade(t, fake)
	require.Error(t, Init("127.0.0.1:1"), "重复 Init 应报错")
	require.NotNil(t, FacadeClient())
	require.Equal(t, "v1", Get("app.yaml"))

	// Close 幂等：FacadeClient 变 nil、Get 返回零值空串
	Close()
	Close()
	require.Nil(t, FacadeClient())
	require.Equal(t, "", Get("app.yaml"), "Close 后内容级 Get 返回零值")
	require.Equal(t, 1, fake.getCount(key), "Close 后不应再触发拉取")

	// Close 后可再 Init：注册表已清空，同坐标重新 load + listen
	require.NoError(t, Init(addr))
	require.Equal(t, "v1", Get("app.yaml"))
	require.Equal(t, 2, fake.getCount(key), "重新 Init 后同坐标应重新 HTTP 拉取（注册表已清空）")
}
