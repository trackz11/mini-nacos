// subscriber 是 M2 验收示例（design-m2 §12）：订阅一个配置与一个服务，
// 把每次事件打印成可 grep 的单行，供 scripts/accept-m2.sh 断言。
//
// 用法：go run ./examples/subscriber --addr 127.0.0.1:8848 --data-id app.yaml --service order-svc
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	mininacos "github.com/trackz11/mini-nacos/sdk/mininacos"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "subscriber:", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", "127.0.0.1:8848", "server address")
	dataID := flag.String("data-id", "app.yaml", "config data id to listen")
	service := flag.String("service", "order-svc", "service to subscribe")
	namespace := flag.String("namespace", "public", "config namespace")
	group := flag.String("group", "DEFAULT_GROUP", "config group")
	name := flag.String("name", "subscriber", "client identity shown in server push logs")
	flag.Parse()

	client, err := mininacos.NewClient(*addr,
		mininacos.WithNamespace(*namespace),
		mininacos.WithClientName(*name))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer client.Close()

	if err := client.Config().Listen(*namespace, *group, *dataID, func(e mininacos.ContentEvent) {
		fmt.Printf("CONFIG %s digest=%s len=%d\n", e.DataID, e.Digest, len(e.Content))
	}); err != nil {
		return fmt.Errorf("listen: %w", err)
	}

	if _, err := client.Naming().Subscribe(context.Background(), *service, func(instances []mininacos.Instance) {
		fmt.Printf("SERVICE %s count=%d\n", *service, len(instances))
		if len(instances) > 0 {
			fmt.Printf("data=%v\n", instances[0].Metadata)
		}
	}); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	fmt.Println("subscriber ready")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	return nil
}
