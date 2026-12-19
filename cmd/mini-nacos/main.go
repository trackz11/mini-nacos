// mini-nacos 是一个用 Go 实现的简易 Nacos 兼容注册中心；本入口仅负责启动 CLI。
package main

import (
	"os"

	"github.com/trackz11/mini-nacos/internal/cmd"
)

func main() {
	if err := cmd.Execute(); err != nil {
		os.Exit(1)
	}
}
