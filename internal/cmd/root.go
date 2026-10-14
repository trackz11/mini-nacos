// Package cmd 定义 mini-nacos 的 cobra 子命令族；main 只调 Execute。
package cmd

import (
	"github.com/spf13/cobra"
)

// Version 语义化版本号，由 version 子命令打印。
const Version = "0.1.0-dev"

// Execute 运行根命令；错误上抛给 main 以决定退出码。
func Execute() error {
	return NewRootCmd().Execute()
}

// NewRootCmd 组装根命令及其子命令（service/config/user 子命令随各自里程碑交付）。
func NewRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:          "mini-nacos",
		Short:        "mini-nacos: a minimal Nacos-compatible registry",
		Version:      Version,
		SilenceUsage: true,
	}
	root.AddCommand(newServerCmd(), newVersionCmd())
	return root
}
