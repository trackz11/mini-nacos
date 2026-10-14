// Package config 定义服务端配置，并实现「默认值 → env → flag」三段式加载与校验。
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/spf13/pflag"
)

// env 前缀为 MININACOS_；duration 一律按 time.ParseDuration 解析。
const (
	envPort       = "MININACOS_PORT"
	envDataDir    = "MININACOS_DATA_DIR"
	envNodeID     = "MININACOS_NODE_ID"
	envCluster    = "MININACOS_CLUSTER"
	envWALSync    = "MININACOS_WAL_SYNC"
	envWALSyncMs  = "MININACOS_WAL_SYNC_MS"
	envLeaseTTL   = "MININACOS_LEASE_TTL"
	envEvictAfter = "MININACOS_EVICT_AFTER"
	envCheckEvery = "MININACOS_CHECK_EVERY"
	envLogLevel   = "MININACOS_LOG_LEVEL"
)

// Config 服务端全部启动配置。
type Config struct {
	Port      int
	DataDir   string
	NodeID    string
	Cluster   []string // M1 必须为空，非空启动报错
	WALSync   string   // "always" | "interval"
	WALSyncMs int      // interval 模式刷盘周期 ms
	LogLevel  string   // debug|info|warn|error
	Heartbeat HeartbeatConfig
}

// HeartbeatConfig 租约与巡检参数。
type HeartbeatConfig struct {
	LeaseTTL   time.Duration // 距最后一次心跳多久判不健康
	EvictAfter time.Duration // 距最后一次心跳多久摘除
	CheckEvery time.Duration // lease 巡检周期
}

// RegisterFlags 按 §4 flag 表把全部配置项注册到 fs；flag 默认值即配置默认值（单源）。
func RegisterFlags(fs *pflag.FlagSet) {
	fs.String("port", "8848", "listen port (1-65535)")
	fs.String("data-dir", "./data", "data directory for WAL")
	fs.String("node", "solo", "node id")
	fs.String("cluster", "", "comma-separated peer addresses; cluster mode lands in M3, must stay empty")
	fs.String("wal-sync", "always", `WAL fsync strategy: "always" or "interval"`)
	fs.String("wal-sync-ms", "200", "fsync interval in ms when wal-sync=interval")
	fs.String("lease-ttl", "15s", "mark instance unhealthy after this long without beat (Go duration)")
	fs.String("evict-after", "30s", "evict instance after this long without beat (Go duration)")
	fs.String("check-every", "1s", "lease sweep interval (Go duration)")
	fs.String("log-level", "info", "log level: debug|info|warn|error")
}

// Load 按「默认值 → env → flag」优先级解析配置，最后统一校验。
// 空字符串 env 视为未设置；错误信息始终携带字段名（flag 名）。
func Load(fs *pflag.FlagSet) (*Config, error) {
	portStr, err := resolve(fs, "port", envPort)
	if err != nil {
		return nil, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return nil, fmt.Errorf("invalid port %q: must be an integer", portStr)
	}

	dataDir, err := resolve(fs, "data-dir", envDataDir)
	if err != nil {
		return nil, err
	}

	nodeID, err := resolve(fs, "node", envNodeID)
	if err != nil {
		return nil, err
	}

	clusterStr, err := resolve(fs, "cluster", envCluster)
	if err != nil {
		return nil, err
	}
	var cluster []string
	for _, peer := range strings.Split(clusterStr, ",") {
		if peer = strings.TrimSpace(peer); peer != "" {
			cluster = append(cluster, peer)
		}
	}

	walSync, err := resolve(fs, "wal-sync", envWALSync)
	if err != nil {
		return nil, err
	}
	walSyncMsStr, err := resolve(fs, "wal-sync-ms", envWALSyncMs)
	if err != nil {
		return nil, err
	}
	walSyncMs, err := strconv.Atoi(walSyncMsStr)
	if err != nil {
		return nil, fmt.Errorf("invalid wal-sync-ms %q: must be an integer", walSyncMsStr)
	}

	leaseTTL, err := resolveDuration(fs, "lease-ttl", envLeaseTTL)
	if err != nil {
		return nil, err
	}
	evictAfter, err := resolveDuration(fs, "evict-after", envEvictAfter)
	if err != nil {
		return nil, err
	}
	checkEvery, err := resolveDuration(fs, "check-every", envCheckEvery)
	if err != nil {
		return nil, err
	}
	logLevel, err := resolve(fs, "log-level", envLogLevel)
	if err != nil {
		return nil, err
	}

	cfg := &Config{
		Port:      port,
		DataDir:   dataDir,
		NodeID:    nodeID,
		Cluster:   cluster,
		WALSync:   walSync,
		WALSyncMs: walSyncMs,
		LogLevel:  logLevel,
		Heartbeat: HeartbeatConfig{
			LeaseTTL:   leaseTTL,
			EvictAfter: evictAfter,
			CheckEvery: checkEvery,
		},
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// validate 落实 §4 全部校验项；任何一项不满足都返回带字段名的错误。
func (c *Config) validate() error {
	if c.Port < 1 || c.Port > 65535 {
		return fmt.Errorf("invalid port %d: must be in 1-65535", c.Port)
	}
	if c.DataDir == "" {
		return fmt.Errorf("invalid data-dir: must not be empty")
	}
	switch c.WALSync {
	case "always", "interval":
	default:
		return fmt.Errorf(`invalid wal-sync %q: must be "always" or "interval"`, c.WALSync)
	}
	if c.Heartbeat.LeaseTTL <= 0 {
		return fmt.Errorf("invalid lease-ttl %s: must be > 0", c.Heartbeat.LeaseTTL)
	}
	if c.Heartbeat.EvictAfter < c.Heartbeat.LeaseTTL {
		return fmt.Errorf("invalid evict-after %s: must be >= lease-ttl (%s)",
			c.Heartbeat.EvictAfter, c.Heartbeat.LeaseTTL)
	}
	if c.Heartbeat.CheckEvery <= 0 {
		return fmt.Errorf("invalid check-every %s: must be > 0", c.Heartbeat.CheckEvery)
	}
	if len(c.Cluster) > 0 {
		return fmt.Errorf("invalid cluster %v: cluster mode lands in M3", c.Cluster)
	}
	return nil
}

// resolve 计算单个配置项的生效值：flag 显式指定 > env > flag 注册时的默认值。
func resolve(fs *pflag.FlagSet, flagName, envName string) (string, error) {
	v, err := fs.GetString(flagName)
	if err != nil {
		return "", fmt.Errorf("read flag --%s: %w", flagName, err)
	}
	if fs.Changed(flagName) {
		return v, nil
	}
	if env := os.Getenv(envName); env != "" {
		return env, nil
	}
	return v, nil
}

// resolveDuration 在 resolve 之上叠加 time.ParseDuration，env 与 flag 走同一条解析路径。
func resolveDuration(fs *pflag.FlagSet, flagName, envName string) (time.Duration, error) {
	s, err := resolve(fs, flagName, envName)
	if err != nil {
		return 0, err
	}
	d, err := time.ParseDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q: %w", flagName, s, err)
	}
	return d, nil
}
