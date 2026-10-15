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

// ExecuteServer 以 server 为缺省子命令运行 CLI：仓库根 main（go run .）直起服务时用。
// 参数原样透传给 server 子命令（--port/--data-dir/--cluster/--auth/--tls…），
// 等价 ./bin/mini-nacos server；完整 CLI 子命令族仍走编译出的二进制。
func ExecuteServer(args []string) error {
	root := NewRootCmd()
	root.SetArgs(append([]string{"server"}, args...))
	return root.Execute()
}

// NewRootCmd 组装根命令及其子命令（user 子命令随 M3 交付）。
func NewRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:          "mini-nacos",
		Short:        "mini-nacos: a minimal Nacos-compatible registry",
		Version:      Version,
		SilenceUsage: true,
	}
	// --server/--token 供 CLI 子命令族（config/service/user/status）使用；
	// --tls/--tls-ca 供启用 TLS 的服务端使用（M7，证书校验强制）
	root.PersistentFlags().String("server", "127.0.0.1:8848", "server address used by CLI subcommands")
	root.PersistentFlags().String("token", "", "JWT token for auth-enabled servers (or MININACOS_TOKEN)")
	root.PersistentFlags().Bool("tls", false, "use https to reach the server (M7)")
	root.PersistentFlags().String("tls-ca", "", "trusted CA PEM file, required with --tls (e.g. data/dev-cert.pem from --tls dev)")
	root.AddCommand(newServerCmd(), newVersionCmd(), newConfigCmd(), newServiceCmd(), newUserCmd(),
		newNamespaceCmd(), newStatusCmd())
	return root
}
