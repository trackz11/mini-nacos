// demo 演示 Go 程序通过 SDK 接入 mini-nacos 的完整交互面：
//
//	注册实例（自动心跳保活）→ 订阅服务 + 客户端负载均衡 → 配置读取与热更新监听 → 优雅下线
//
// 运行（先起一个 server，并在另一个终端用 CLI/curl 发布配置与注册对端实例观察效果）：
//
//	go run ./examples/demo --addr 127.0.0.1:8848
//	./bin/mini-nacos config publish --server 127.0.0.1:8848 --data-id app.yaml --content 'replicas: 1'
//	curl -X POST localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
//	     -d '{"serviceName":"user-svc","ip":"10.0.0.2","port":8080}'
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	mininacos "github.com/trackz11/mini-nacos/sdk/mininacos"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8848", "server address")
	selfService := flag.String("service", "order-svc", "register self as this service")
	discoverService := flag.String("discover", "user-svc", "subscribe and pick from this service")
	dataID := flag.String("data-id", "app.yaml", "config data id to listen")
	ttl := flag.Duration("duration", 30*time.Second, "run duration before graceful shutdown")
	flag.Parse()

	if err := run(*addr, *selfService, *discoverService, *dataID, *ttl); err != nil {
		fmt.Fprintln(os.Stderr, "demo:", err)
		os.Exit(1)
	}
}

func run(addr, selfService, discoverService, dataID string, ttl time.Duration) error {
	// 1. 建连：一条 WebSocket + 一个 HTTP 客户端；WithClientName 让服务端
	//    推送日志能标识"推给了谁"（不传则回退用连接 ip:port）
	client, err := mininacos.NewClient(addr,
		mininacos.WithClientName(selfService),
		mininacos.WithHeartbeatInterval(2*time.Second), // 演示用更密的心跳（默认 5s）
		mininacos.WithBackoff(500*time.Millisecond, 3*time.Second))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer client.Close()
	fmt.Printf("[conn] connected to %s\n", addr)

	// 2. 注册自己为实例：SDK 自动心跳保活；beat 404 会自动重注册
	selfIP, selfPort := "127.0.0.1", 18080
	if err := client.Naming().Register(context.Background(), selfService, selfIP, selfPort,
		mininacos.WithWeight(2),
		mininacos.WithMetadata(map[string]string{"app": "demo"})); err != nil {
		return fmt.Errorf("register: %w", err)
	}
	fmt.Printf("[reg ] registered %s %s:%d (weight=2), heartbeat auto every 2s\n", selfService, selfIP, selfPort)

	// 3. 订阅对端服务：实例变化自动推送，Picker 做加权轮询
	picker, err := client.Naming().Subscribe(context.Background(), discoverService,
		func(instances []mininacos.Instance) {
			fmt.Printf("[sub ] %s changed -> %d instance(s)\n", discoverService, len(instances))
		})
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	// 4. 配置：一次性拉取 + 热更新监听（digest 去重，断线重连自动补齐）
	if cfg, err := client.Config().Get(context.Background(), "public", "DEFAULT_GROUP", dataID); err == nil {
		fmt.Printf("[cfg ] initial content of %s: %q\n", dataID, cfg.Content)
	} else {
		fmt.Printf("[cfg ] %s not published yet (%v), waiting for push...\n", dataID, err)
	}
	if err := client.Config().Listen("public", "DEFAULT_GROUP", dataID, func(e mininacos.ContentEvent) {
		fmt.Printf("[cfg ] updated %s -> %q (digest=%s...)\n", e.DataID, e.Content, e.Digest[:8])
	}); err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	// 5. 主循环：每秒 Pick 一个对端实例模拟调用；到时优雅下线
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	deadline := time.After(ttl)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			fmt.Println("\n[exit] interrupted")
			return finish(client, selfService, selfIP, selfPort)
		case <-deadline:
			fmt.Println("\n[exit] duration reached")
			return finish(client, selfService, selfIP, selfPort)
		case <-tick.C:
			if inst, ok := picker.Pick(); ok {
				fmt.Printf("[pick] %s -> %s:%d (weight=%.0f)\n", discoverService, inst.IP, inst.Port, inst.Weight)
			} else {
				fmt.Printf("[pick] %s has no eligible instance yet\n", discoverService)
			}
		}
	}
}

func finish(client *mininacos.Client, service, ip string, port int) error {
	if err := client.Naming().Deregister(context.Background(), service, ip, port); err != nil {
		fmt.Printf("[reg ] deregister: %v\n", err)
	} else {
		fmt.Printf("[reg ] deregistered %s %s:%d\n", service, ip, port)
	}
	return client.Close() // Close 也会尽力注销残余实例并停止心跳
}
