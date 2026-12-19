package cmd

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/trackz11/mini-nacos/internal/bootstrap"
	"github.com/trackz11/mini-nacos/internal/config"
)

func newServerCmd() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "server",
		Short: "Start the registry server",
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := config.Load(cmd.Flags())
			if err != nil {
				return err
			}
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return bootstrap.Run(ctx, cfg)
		},
	}
	// flag 注册收口在 config 包（默认值单源），此处仅挂载
	config.RegisterFlags(cmd.Flags())
	return cmd
}
