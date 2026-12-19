// examples/config-holder 演示「全局配置对象热更新」的推荐姿势：
//
//   - 整个进程持有一个 Client（单连接：WS 推送 + 心跳都走它）
//   - 全局配置用 atomic.Pointer[AppConfig] 整体替换（copy-on-write），读侧无锁
//   - 回调里只做「解析 → Store 新对象」，绝不原地修改字段
//
// 运行：go run ./examples/config-holder --addr 127.0.0.1:8848
// 期间执行 `mini-nacos config publish --data-id app.yaml --content 'replicas: 9'`
// 可观察全局对象被整体换成新值。
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/trackz11/mini-nacos/sdk/mininacos"
)

// AppConfig 业务侧真正消费的配置对象：不可变（字段不对外暴露写入口），
// 更新 = 用新对象整体替换旧对象，而不是改字段。
type AppConfig struct {
	Replicas int    `json:"replicas"`
	Mode     string `json:"mode"`
}

// holder 全局配置持有者。包内各处通过 loadAppConfig() 读快照；
// 启动即初始化零值对象，任何时刻 Load() 都非 nil。
type configHolder struct {
	v atomic.Pointer[AppConfig]
}

var holder configHolder

func init() { holder.v.Store(&AppConfig{}) }

// load 读当前配置快照（无锁；拿到的是完整对象，不会被半更新污染）。
func load() AppConfig { return *holder.v.Load() }

// store 解析并整体替换；解析失败保留旧值并报错（坏配置不应清空线上配置）。
func store(content string) error {
	// 这里按需换 yaml.Unmarshal / json.Unmarshal；本示例只认简单 kv
	var cfg AppConfig
	if _, err := fmt.Sscanf(content, "replicas: %d", &cfg.Replicas); err != nil {
		return fmt.Errorf("parse config: %w", err)
	}
	holder.v.Store(&cfg)
	return nil
}

func main() {
	addr := "127.0.0.1:8848"
	failoverDir := ""
	args := os.Args[1:]
	for i := 0; i < len(args)-1; i++ {
		if args[i] == "--addr" {
			addr = args[i+1]
		}
		if args[i] == "--failover" {
			failoverDir = args[i+1]
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	opts := []mininacos.Option{
		mininacos.WithHeartbeatInterval(5 * time.Second),
		mininacos.WithBackoff(500*time.Millisecond, 5*time.Second),
	}
	if failoverDir != "" {
		// 容灾快照：服务端全挂时以本地最后已知值降级启动（design-m8 §1）
		opts = append(opts, mininacos.WithFailoverCache(failoverDir))
	}
	client, err := mininacos.NewClient(addr, opts...)
	if err != nil {
		fmt.Println("connect failed:", err)
		os.Exit(1)
	}
	defer client.Close()

	// ① 启动即拉一次，快速失败（服务端不可用/配置不存在当场暴露）
	if cfg, err := client.Config().Get(ctx, "public", "DEFAULT_GROUP", "app.yaml"); err == nil {
		if err := store(cfg.Content); err != nil {
			fmt.Println("initial parse:", err)
		}
	} else {
		fmt.Println("initial get:", err, "（继续监听，配置出现后会被推送）")
	}

	// ② 监听热更新：digest 变化才回调，回调里解析 + 整体替换
	err = client.Config().Listen("public", "DEFAULT_GROUP", "app.yaml", func(e mininacos.ContentEvent) {
		if err := store(e.Content); err != nil {
			fmt.Println("[config] 更新被拒绝（保留旧值）:", err)
			return
		}
		src := "推送"
		if e.FromCache {
			src = "容灾快照"
		}
		fmt.Printf("[config] 热更新生效（%s）: %+v\n", src, load())
	})
	if err != nil {
		fmt.Println("listen failed:", err)
		os.Exit(1)
	}

	// ③ 业务读法：任意时刻 load() 拿一致快照，无锁
	fmt.Printf("[boot] 当前配置: %+v\n", load())
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			fmt.Println("bye")
			return
		case <-ticker.C:
			cfg := load()
			fmt.Printf("[read] replicas=%d（无锁快照）\n", cfg.Replicas)
		}
	}
}
