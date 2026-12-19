// 根 main：go run . 直接启动服务（等价 ./bin/mini-nacos server，参数原样透传：
// go run . --port 8848 --data-dir ./data）。
// 完整 CLI 子命令族（config/service/user/status…）仍用 make build 出的 ./bin/mini-nacos。
package main

import (
	"os"

	"github.com/trackz11/mini-nacos/internal/cmd"
)

func main() {
	if err := cmd.ExecuteServer(os.Args[1:]); err != nil {
		os.Exit(1)
	}
}
