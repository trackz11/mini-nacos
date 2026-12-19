// examples/facade-demo 演示傻瓜式门面（design-m9 §13）：Init 一次，之后
// Get / Group / LoadAndListen / Services 直接用，全程无需持有 Client。
//
// 运行：go run ./examples/facade-demo --addr 127.0.0.1:8848
// 期间执行 `mini-nacos config publish --data-id app.yaml --content 'replicas: 9'`
// 可观察 Holder 热更新；注册一个服务实例后可观察 Pick 命中：
//
//	mini-nacos service register --service order-svc --ip 10.0.0.1 --port 8001
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/trackz11/mini-nacos/sdk/mininacos"
)

// AppConfig 演示用业务配置：只认 "replicas: N" 简单 kv（值语义，整体替换）。
type AppConfig struct {
	Replicas int
}

// decodeAppConfig 自定义解码（yaml/properties 由用户解析，SDK 不加依赖）。
func decodeAppConfig(s string) (AppConfig, error) {
	var cfg AppConfig
	if _, err := fmt.Sscanf(s, "replicas: %d", &cfg.Replicas); err != nil {
		return AppConfig{}, fmt.Errorf("parse %q: %w", s, err)
	}
	return cfg, nil
}

func main() {
	// 手写 flag 解析（与 examples/config-holder 风格一致）
	addr, namespace, group := "127.0.0.1:8848", "public", "DEFAULT_GROUP"
	dataID, service, duration, name := "app.yaml", "order-svc", 0, "facade-demo" // duration 秒；0 = 一直跑
	args := os.Args[1:]
	for i := 0; i < len(args)-1; i++ {
		v := args[i+1]
		switch args[i] {
		case "--addr":
			addr = v
		case "--namespace":
			namespace = v
		case "--group":
			group = v
		case "--data-id":
			dataID = v
		case "--service":
			service = v
		case "--name":
			name = v
		case "--duration":
			_, _ = fmt.Sscanf(v, "%d", &duration)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := mininacos.Init(addr,
		mininacos.WithNamespace(namespace),
		mininacos.WithClientName(name)); err != nil {
		fmt.Println("[boot] init failed:", err)
		os.Exit(1)
	}
	defer mininacos.Close() // 幂等；下面各退出分支显式打印 [exit]
	fmt.Printf("[boot] connected %s (ns=%s group=%s)\n", addr, namespace, group)

	// ① 内容级 Get（完整三元组）：SDK 内部拉初值 + 挂监听，之后纯内存、推送自动替换
	if content := mininacos.GetConfig(namespace, group, dataID); content != "" {
		fmt.Printf("[cfg ] %s = %s\n", dataID, content)
	} else {
		fmt.Printf("[cfg ] %s 未发布或未加载\n", dataID)
	}

	// ② 分组门面：同一注册表，无额外状态
	fmt.Printf("[read] Group(%s, %s).Get(%s) = %q\n",
		namespace, group, dataID, mininacos.Group(namespace, group).Get(dataID))

	// ③ 托管热更新：拿 Holder，任意时刻读最新快照（decode 失败保留旧值）
	holder, err := mininacos.LoadAndListenConfig(namespace, group, dataID, decodeAppConfig)
	if err != nil {
		fmt.Println("[boot] load and listen failed:", err)
		os.Exit(1)
	}

	// ④ 周期演示：配置变化打印 Holder 快照，服务目录 Pick 打印命中实例
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	done := make(chan struct{}) // --duration 到点
	if duration > 0 {
		time.AfterFunc(time.Duration(duration)*time.Second, func() { close(done) })
	}

	last, warned := -1, false
	for {
		select {
		case <-ctx.Done():
			fmt.Println("[exit] signal received")
			mininacos.Close()
			return
		case <-done:
			fmt.Println("[exit] duration reached")
			mininacos.Close()
			return
		case <-ticker.C:
			if holder.Loaded() {
				if v := holder.Get(); v.Replicas != last {
					last = v.Replicas
					fmt.Printf("[cfg ] 热更新快照: replicas=%d\n", v.Replicas)
				}
			} else if !warned {
				warned = true
				fmt.Println("[cfg ] 配置尚未加载（未发布或解码失败），继续等待推送")
			}
			if inst, ok := mininacos.Services().Pick(service); ok {
				fmt.Printf("[pick] %s -> %s:%d\n", service, inst.IP, inst.Port)
			} else {
				fmt.Printf("[pick] %s 无可用实例（未注册或首批推送未到）\n", service)
			}
		}
	}
}
