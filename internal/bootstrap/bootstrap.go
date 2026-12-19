// Package bootstrap 是装配根：依赖组装、启动恢复与优雅退出。
// 单机：OpenLogStore → 三状态机 → Router → standalone（构造即恢复）。
// 集群（M3）：同一 Router 交给 raft.Node，写仅 Leader、Follower 由 server 层代理转发；
// naming 巡检随领导权启停，新 Leader 先接管宽限（design-m3 §4.8）。
package bootstrap

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/trackz11/mini-nacos/frontend"
	"github.com/trackz11/mini-nacos/internal/authsvc"
	"github.com/trackz11/mini-nacos/internal/config"
	"github.com/trackz11/mini-nacos/internal/configsvc"
	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/consensus/standalone"
	"github.com/trackz11/mini-nacos/internal/metrics"
	"github.com/trackz11/mini-nacos/internal/naming"
	"github.com/trackz11/mini-nacos/internal/nssvc"
	"github.com/trackz11/mini-nacos/internal/raft"
	"github.com/trackz11/mini-nacos/internal/ratelimit"
	"github.com/trackz11/mini-nacos/internal/server"
	"github.com/trackz11/mini-nacos/internal/storage"
	"github.com/trackz11/mini-nacos/internal/tlsconf"
	"github.com/trackz11/mini-nacos/internal/tracing"
	"github.com/trackz11/mini-nacos/internal/ws"
)

// shutdownTimeout 优雅退出上限；超时强制返回，避免进程吊死。
const shutdownTimeout = 10 * time.Second

// app 持有全部组件；buildApp 失败与 Run 退出都经 close 逆序回收。
type app struct {
	logger *slog.Logger
	gw     *ws.Gateway
	svc    *naming.Service
	cfgSvc *configsvc.Service
	cons   consensus.Consensus
	srv    *http.Server
}

// snapshotAgg 聚合四个状态机的全量导出/恢复（design-m3 §4.6 + design-m5 §1.1）。
type snapshotAgg struct {
	namingSvc *naming.Service
	configSvc *configsvc.Service
	authSvc   *authsvc.Service
	nsSvc     *nssvc.Service
}

type snapshotPayload struct {
	Naming []byte `json:"naming"`
	Config []byte `json:"config"`
	Auth   []byte `json:"auth,omitempty"`
	NS     []byte `json:"ns,omitempty"`
}

func (a *snapshotAgg) Snapshot() ([]byte, error) {
	nData, err := a.namingSvc.SnapshotData()
	if err != nil {
		return nil, err
	}
	cData, err := a.configSvc.SnapshotData()
	if err != nil {
		return nil, err
	}
	p := snapshotPayload{Naming: nData, Config: cData}
	if a.authSvc != nil {
		aData, err := a.authSvc.SnapshotData()
		if err != nil {
			return nil, err
		}
		p.Auth = aData
	}
	if a.nsSvc != nil {
		nsData, err := a.nsSvc.SnapshotData()
		if err != nil {
			return nil, err
		}
		p.NS = nsData
	}
	return json.Marshal(p)
}

func (a *snapshotAgg) Restore(data []byte) error {
	var p snapshotPayload
	if err := json.Unmarshal(data, &p); err != nil {
		return err
	}
	if err := a.namingSvc.RestoreData(p.Naming); err != nil {
		return fmt.Errorf("restore naming: %w", err)
	}
	if err := a.configSvc.RestoreData(p.Config); err != nil {
		return fmt.Errorf("restore config: %w", err)
	}
	if a.authSvc != nil && len(p.Auth) > 0 {
		if err := a.authSvc.RestoreData(p.Auth); err != nil {
			return fmt.Errorf("restore auth: %w", err)
		}
	}
	if a.nsSvc != nil && len(p.NS) > 0 {
		if err := a.nsSvc.RestoreData(p.NS); err != nil {
			return fmt.Errorf("restore namespaces: %w", err)
		}
	}
	return nil
}

// standaloneInfo 单机模式的 ClusterInfo：恒为 Leader。
type standaloneInfo struct{ nodeID string }

func (s standaloneInfo) IsLeader() bool     { return true }
func (s standaloneInfo) LeaderAddr() string { return "" } // 单机无转发
func (s standaloneInfo) StatusSnapshot() any {
	return map[string]any{"nodeId": s.nodeID, "state": "leader", "mode": "standalone"}
}

// buildApp 完成装配并启动巡检/选主；不监听端口（ListenAndServe 由 Run 发起）。
func buildApp(ctx context.Context, cfg *config.Config, logger *slog.Logger) (*app, error) {
	store, err := storage.OpenLogStore(filepath.Join(cfg.DataDir, "wal"), filepath.Join(cfg.DataDir, "snapshot"),
		cfg.WALSync, time.Duration(cfg.WALSyncMs)*time.Millisecond)
	if err != nil {
		return nil, fmt.Errorf("open wal: %w", err)
	}

	svc := naming.New(cfg.Heartbeat, nil, logger)
	cfgSvc := configsvc.New(logger)
	nsSvc := nssvc.New(logger)

	// 鉴权服务（--auth 关闭时也构造：状态机数据仍随日志复制，开关只影响请求层）
	var authSvc *authsvc.Service
	var raftHandler http.Handler
	var clusterInfo server.ClusterInfo
	if cfg.Auth {
		secret, err := loadOrCreateSecret(cfg)
		if err != nil {
			_ = store.Close()
			return nil, err
		}
		authSvc = authsvc.New(secret, logger)
	}

	// Router：一条日志按命令类型分发给三个状态机（design-m2 §4.2 + design-m3 §4.7）
	router := consensus.NewRouter()
	for _, ct := range []consensus.CommandType{
		consensus.CmdRegister, consensus.CmdDeregister,
		consensus.CmdMarkUnhealthy, consensus.CmdMarkHealthy, consensus.CmdEvict,
		consensus.CmdUpdateService, consensus.CmdUpdateInstanceWeight,
	} {
		router.Register(ct, svc)
	}
	for _, ct := range []consensus.CommandType{
		consensus.CmdPublishConfig, consensus.CmdDeleteConfig,
		consensus.CmdPublishBeta, consensus.CmdBetaRelease, consensus.CmdBetaAbandon,
	} {
		router.Register(ct, cfgSvc)
	}
	if authSvc != nil {
		router.Register(consensus.CmdUpsertUser, authSvc)
		router.Register(consensus.CmdDeleteUser, authSvc)
		router.Register(consensus.CmdRevokeToken, authSvc)
	}
	router.Register(consensus.CmdCreateNamespace, nsSvc)
	router.Register(consensus.CmdDeleteNamespace, nsSvc)

	var cons consensus.Consensus
	var raftNode *raft.Node
	snap := &snapshotAgg{namingSvc: svc, configSvc: cfgSvc, authSvc: authSvc, nsSvc: nsSvc}
	// 探测器默认停用（集群分支随领导权启停）；单机模式恒为 Leader，在此开启
	svc.SetProbeEnabled(len(cfg.Cluster) == 0)
	if len(cfg.Cluster) == 0 {
		// 单机模式：直通实现，行为与 M1/M2 一致
		cons, err = standalone.New(cfg.NodeID, store, router)
		if err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("recover from wal: %w", err)
		}
		clusterInfo = standaloneInfo{nodeID: cfg.NodeID}
	} else {
		// 集群模式：Raft 选主 + 复制；巡检随领导权启停
		peers := map[string]string{}
		for _, entry := range cfg.Cluster {
			name, addr, _ := strings.Cut(entry, "=")
			peers[name] = addr
		}
		node, err := raft.New(raft.DefaultConfig(cfg.NodeID, peers), store, router, snap,
			raft.NewHTTPTransport(), logger)
		if err != nil {
			_ = store.Close()
			return nil, fmt.Errorf("start raft: %w", err)
		}
		node.OnLeaderChange(func(leader bool) {
			if leader {
				svc.SetLeaseCheckEnabled(false) // 先停，再宽限，再开（design-m3 §4.8）
				svc.TakeoverLeases()
				svc.SetLeaseCheckEnabled(true)
				svc.SetProbeEnabled(true) // 持久实例探测同样仅 Leader 执行（design-m6 §2.2）
			} else {
				svc.SetLeaseCheckEnabled(false)
				svc.SetProbeEnabled(false)
			}
		})
		svc.SetLeaseCheckEnabled(false) // 初始 Follower，当选后再开
		svc.SetProbeEnabled(false)
		cons = node
		raftNode = node
		raftHandler = raft.HTTPHandler(node)
		clusterInfo = node
	}

	svc.BindConsensus(cons)
	cfgSvc.BindConsensus(cons)
	nsSvc.BindConsensus(cons)
	if authSvc != nil {
		authSvc.BindConsensus(cons)
	}
	svc.SetProbeConfig(naming.ProbeConfig{ // 探测参数零值由 naming 取默认（design-m6 §2.3）
		Interval:       cfg.Heartbeat.ProbeInterval,
		Timeout:        cfg.Heartbeat.ProbeTimeout,
		UnhealthyAfter: cfg.Heartbeat.ProbeUnhealthyAfter,
	})
	svc.Start(ctx)

	// 线性一致读能力：raft/standalone 均实现 LinearizableReader（design-m4 §4.2）
	var reader consensus.LinearizableReader
	if lr, ok := cons.(consensus.LinearizableReader); ok {
		reader = lr
	}
	go pollGauges(ctx, svc, cfgSvc, raftNode)

	// M7 契约装配：限流（0 = Noop，行为与 M6 一致）与 trace（恒启用默认实现）
	limiter := ratelimit.Noop()
	if cfg.RateLimit > 0 {
		burst := cfg.RateBurst
		if burst == 0 {
			burst = cfg.RateLimit
		}
		limiter = ratelimit.PerIP(float64(cfg.RateLimit), burst)
	}

	// M7 TLS：Source 契约（dev 自签 / 文件证书），off = 纯 HTTP
	var tlsCfg *tls.Config
	switch cfg.TLSMode {
	case "dev":
		src := tlsconf.DevSelfSigned()
		tlsCfg, err = src.TLSConfig()
		if err == nil {
			// 导出自签证书供 CLI --tls-ca / SDK RootCAs 加载（可验证信任，不提供跳过校验的捷径）
			certPath := filepath.Join(cfg.DataDir, "dev-cert.pem")
			if err = os.MkdirAll(cfg.DataDir, 0o755); err == nil {
				err = src.WriteCertPEM(certPath)
			}
			if err == nil {
				logger.Info("tls enabled (dev self-signed; export for clients)",
					slog.String("cert", certPath))
			}
		}
	case "file":
		tlsCfg, err = tlsconf.FromFiles(cfg.TLSCert, cfg.TLSKey).TLSConfig()
		if err == nil {
			logger.Info("tls enabled", slog.String("mode", cfg.TLSMode))
		}
	}
	if err != nil {
		_ = store.Close()
		return nil, fmt.Errorf("tls: %w", err)
	}

	gw := ws.New(cfgSvc, svc, logger)

	a := &app{
		logger: logger,
		gw:     gw,
		svc:    svc,
		cfgSvc: cfgSvc,
		cons:   cons,
		srv: &http.Server{
			Addr: fmt.Sprintf(":%d", cfg.Port),
			Handler: server.New(server.Options{
				Naming:        svc,
				Config:        cfgSvc,
				Auth:          authSvc,
				NS:            nsSvc,
				NodeID:        cfg.NodeID,
				WSHandler:     gw.Handler(),
				RaftHandler:   raftHandler,
				Cluster:       clusterInfo,
				Subscriptions: gw,
				ConsoleFS:     frontend.Dist(),
				Reader:        reader,
				Metrics:       metrics.Default,
				Tracer:        tracing.Default(),
				Limiter:       limiter,
				Logger:        logger,
			}),
			TLSConfig:         tlsCfg,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}

	// --auth on 且用户表为空：日志打印一次性 bootstrap token（design-m3 §6.3）
	if authSvc != nil && authSvc.Count() == 0 {
		logger.Info("auth enabled with empty user table; one-time bootstrap token for first admin",
			slog.String("bootstrapToken", authSvc.IssueBootstrapToken()),
			slog.String("usage", "POST /v1/auth/user with header X-Bootstrap-Token (valid 10m)"))
	}
	return a, nil
}

func (a *app) close() {
	if a.gw != nil {
		a.gw.Close() // 先断推送连接，避免退出期写半截
	}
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
		_ = a.cons.Close() // 内部关闭并刷盘存储
	}
}

// pollGauges 周期采集业务与 Raft 指标到全局注册表（design-m4 §3）；
// raftNode 为 nil（单机）时跳过 Raft 三项。
func pollGauges(ctx context.Context, svc *naming.Service, cfgSvc *configsvc.Service, raftNode *raft.Node) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			metrics.Default.Set("mini_nacos_naming_instances", float64(svc.InstanceCount()), nil)
			metrics.Default.Set("mini_nacos_config_total", float64(cfgSvc.Count()), nil)
			if raftNode != nil {
				st := raftNode.Status()
				metrics.Default.Set("mini_nacos_raft_term", float64(st.Term), nil)
				metrics.Default.Set("mini_nacos_raft_commit_index", float64(st.CommitIndex), nil)
				metrics.Default.Set("mini_nacos_raft_applied_index", float64(raftNode.AppliedIndex()), nil)
			}
		}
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
		// TLS 配置已挂在 srv.TLSConfig（REST 与 /ws 的 wss 同时生效）
		var err error
		if a.srv.TLSConfig != nil {
			err = a.srv.ListenAndServeTLS("", "")
		} else {
			err = a.srv.ListenAndServe()
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
			return
		}
		serveErr <- nil
	}()

	logger.Info("mini-nacos listening",
		slog.String("addr", a.srv.Addr),
		slog.String("node", cfg.NodeID),
		slog.String("data_dir", cfg.DataDir),
		slog.Int("cluster_size", len(cfg.Cluster)))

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

// loadOrCreateSecret 取 JWT 密钥：flag 优先，否则读 {DataDir}/auth-secret，无则生成。
func loadOrCreateSecret(cfg *config.Config) ([]byte, error) {
	if cfg.AuthSecret != "" {
		return []byte(cfg.AuthSecret), nil
	}
	path := filepath.Join(cfg.DataDir, "auth-secret")
	if raw, err := os.ReadFile(path); err == nil && len(raw) >= 32 {
		return raw, nil
	}
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return nil, err
	}
	secret := []byte(hex.EncodeToString(buf))
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.WriteFile(path, secret, 0o600); err != nil {
		return nil, err
	}
	return secret, nil
}

// levelOf 把日志级别字符串映射到 slog 级别；未知值按 info 处理。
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
