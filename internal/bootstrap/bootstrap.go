// Package bootstrap 是装配根：依赖组装、启动恢复与优雅退出（规格 §9）。
// 装配顺序 OpenWAL → naming → standalone（构造即恢复）→ BindConsensus → 巡检 → HTTP；
// 退出按逆序：http.Shutdown → naming.Close → cons.Close（内部关闭 WAL）。
package bootstrap

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"github.com/zelinw/mini-nacos/internal/config"
	"github.com/zelinw/mini-nacos/internal/consensus"
	"github.com/zelinw/mini-nacos/internal/consensus/standalone"
	"github.com/zelinw/mini-nacos/internal/naming"
	"github.com/zelinw/mini-nacos/internal/server"
	"github.com/zelinw/mini-nacos/internal/storage"
)

// shutdownTimeout 优雅退出上限；超时强制返回，避免进程吊死。
const shutdownTimeout = 10 * time.Second

// app 持有全部组件；buildApp 失败与 Run 退出都经 close 逆序回收。
type app struct {
	logger *slog.Logger
	svc    *naming.Service
	cons   consensus.Consensus
	srv    *http.Server
}

// buildApp 完成装配并启动巡检；不监听端口（ListenAndServe 由 Run 发起）。
func buildApp(ctx context.Context, cfg *config.Config, logger *slog.Logger) (*app, error) {
	wal, err := storage.OpenWAL(filepath.Join(cfg.DataDir, "wal"), cfg.WALSync,
		time.Duration(cfg.WALSyncMs)*time.Millisecond)
	if err != nil {
		return nil, fmt.Errorf("open wal: %w", err)
	}
	svc := naming.New(cfg.Heartbeat, nil, logger)
	cons, err := standalone.New(cfg.NodeID, wal, svc) // 构造即恢复：WAL 重放
	if err != nil {
		_ = wal.Close()
		return nil, fmt.Errorf("recover from wal: %w", err)
	}
	svc.BindConsensus(cons)
	svc.Start(ctx)

	a := &app{
		logger: logger,
		svc:    svc,
		cons:   cons,
		srv: &http.Server{
			Addr:              fmt.Sprintf(":%d", cfg.Port),
			Handler:           server.WithMiddleware(server.New(svc, cfg.NodeID, logger), logger),
			ReadHeaderTimeout: 5 * time.Second,
		},
	}
	return a, nil
}

func (a *app) close() {
	if a.srv != nil {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := a.srv.Shutdown(shutdownCtx); err != nil {
			a.logger.Error("shutdown http server", slog.String("err", err.Error()))
		}
	}
	if a.svc != nil {
		a.svc.Close()
	}
	if a.cons != nil {
		_ = a.cons.Close() // 内部关闭并刷盘 WAL
	}
}

// Run 启动 mini-nacos 并阻塞直到 ctx 取消（SIGINT/SIGTERM）或监听失败。
func Run(ctx context.Context, cfg *config.Config) error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: levelOf(cfg.LogLevel)}))
	slog.SetDefault(logger)

	a, err := buildApp(ctx, cfg, logger)
	if err != nil {
		return err
	}

	serveErr := make(chan error, 1)
	go func() {
		if err := a.srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	logger.Info("mini-nacos listening",
		slog.String("addr", a.srv.Addr),
		slog.String("node", cfg.NodeID),
		slog.String("data_dir", cfg.DataDir))

	select {
	case err := <-serveErr:
		a.close()
		if err != nil {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	case <-ctx.Done():
	}
	a.close()
	logger.Info("mini-nacos stopped", slog.String("node", cfg.NodeID))
	return nil
}

// levelOf 把日志级别字符串映射到 slog 级别；未知值按 info 处理（§4 未将 log-level 列入校验项）。
func levelOf(s string) slog.Level {
	switch s {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
