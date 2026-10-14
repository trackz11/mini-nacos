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
	envAuth       = "MININACOS_AUTH"
	envAuthSecret = "MININACOS_AUTH_SECRET"
	envProbeIntvl = "MININACOS_PROBE_INTERVAL"
	envProbeTout  = "MININACOS_PROBE_TIMEOUT"
	envProbeFail  = "MININACOS_PROBE_UNHEALTHY_AFTER"
	envTLSMode    = "MININACOS_TLS"
	envTLSCert    = "MININACOS_TLS_CERT"
	envTLSKey     = "MININACOS_TLS_KEY"
	envRateLimit  = "MININACOS_RATE_LIMIT"
	envRateBurst  = "MININACOS_RATE_BURST"
)

// Config 服务端全部启动配置。
type Config struct {
	Port       int
	DataDir    string
	NodeID     string
	Cluster    []string // 空 = 单机；M3 集群格式 "n1=host:port,n2=host:port,n3=host:port"（3/5 节点）
	WALSync    string   // "always" | "interval"
	WALSyncMs  int      // interval 模式刷盘周期 ms
	LogLevel   string   // debug|info|warn|error
	Auth       bool     // M3：开启 JWT 鉴权
	AuthSecret string   // JWT 密钥；空则自动生成并落 {DataDir}/auth-secret
	// M7：TLS 与限流（design-m7），默认零值 = 关闭，行为与 M6 一致
	TLSMode   string // off|dev|file
	TLSCert   string // file 模式证书 PEM
	TLSKey    string // file 模式私钥 PEM
	RateLimit int    // 每 IP 每秒请求数；0 = 不限流
	RateBurst int    // 每 IP 桶容量；0 = 取 RateLimit
	Heartbeat HeartbeatConfig
}

// HeartbeatConfig 租约与巡检参数。
type HeartbeatConfig struct {
	LeaseTTL   time.Duration // 距最后一次心跳多久判不健康
	EvictAfter time.Duration // 距最后一次心跳多久摘除
	CheckEvery time.Duration // lease 巡检周期
	// 持久实例服务端探测参数（M6，design-m6 §2.3）；零值由 naming 取默认 5s/2s/3。
	ProbeInterval       time.Duration // 探测周期（仅 Leader 执行）
	ProbeTimeout        time.Duration // 单次探测超时
	ProbeUnhealthyAfter int           // 连续失败 N 次判不健康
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
	fs.String("probe-interval", "5s", "persistent-instance probe interval, leader only (Go duration)")
	fs.String("probe-timeout", "2s", "per-probe timeout for tcp/http checks (Go duration)")
	fs.String("probe-unhealthy-after", "3", "consecutive probe failures before marking unhealthy")
	fs.String("log-level", "info", "log level: debug|info|warn|error")
	fs.String("auth", "false", "enable JWT auth (M3)")
	fs.String("auth-secret", "", "JWT secret; auto-generated and stored under data-dir if empty")
	fs.String("tls", "off", `TLS mode: "off", "dev" (in-memory self-signed) or "file" (M7)`)
	fs.String("tls-cert", "", "TLS certificate PEM file (tls=file)")
	fs.String("tls-key", "", "TLS private key PEM file (tls=file)")
	fs.String("rate-limit", "0", "per-IP requests per second; 0 disables rate limiting (M7)")
	fs.String("rate-burst", "0", "per-IP token bucket burst; defaults to rate-limit (M7)")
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
	probeInterval, err := resolveDuration(fs, "probe-interval", envProbeIntvl)
	if err != nil {
		return nil, err
	}
	probeTimeout, err := resolveDuration(fs, "probe-timeout", envProbeTout)
	if err != nil {
		return nil, err
	}
	probeFailStr, err := resolve(fs, "probe-unhealthy-after", envProbeFail)
	if err != nil {
		return nil, err
	}
	probeUnhealthyAfter, err := strconv.Atoi(probeFailStr)
	if err != nil {
		return nil, fmt.Errorf("invalid probe-unhealthy-after %q: must be an integer", probeFailStr)
	}
	logLevel, err := resolve(fs, "log-level", envLogLevel)
	if err != nil {
		return nil, err
	}
	authStr, err := resolve(fs, "auth", envAuth)
	if err != nil {
		return nil, err
	}
	auth, err := strconv.ParseBool(authStr)
	if err != nil {
		return nil, fmt.Errorf("invalid auth %q: must be true|false", authStr)
	}
	authSecret, err := resolve(fs, "auth-secret", envAuthSecret)
	if err != nil {
		return nil, err
	}
	tlsMode, err := resolve(fs, "tls", envTLSMode)
	if err != nil {
		return nil, err
	}
	tlsCert, err := resolve(fs, "tls-cert", envTLSCert)
	if err != nil {
		return nil, err
	}
	tlsKey, err := resolve(fs, "tls-key", envTLSKey)
	if err != nil {
		return nil, err
	}
	rateLimitStr, err := resolve(fs, "rate-limit", envRateLimit)
	if err != nil {
		return nil, err
	}
	rateLimit, err := strconv.Atoi(rateLimitStr)
	if err != nil {
		return nil, fmt.Errorf("invalid rate-limit %q: must be an integer", rateLimitStr)
	}
	rateBurstStr, err := resolve(fs, "rate-burst", envRateBurst)
	if err != nil {
		return nil, err
	}
	rateBurst, err := strconv.Atoi(rateBurstStr)
	if err != nil {
		return nil, fmt.Errorf("invalid rate-burst %q: must be an integer", rateBurstStr)
	}

	cfg := &Config{
		Port:       port,
		DataDir:    dataDir,
		NodeID:     nodeID,
		Cluster:    cluster,
		WALSync:    walSync,
		WALSyncMs:  walSyncMs,
		LogLevel:   logLevel,
		Auth:       auth,
		AuthSecret: authSecret,
		TLSMode:    tlsMode,
		TLSCert:    tlsCert,
		TLSKey:     tlsKey,
		RateLimit:  rateLimit,
		RateBurst:  rateBurst,
		Heartbeat: HeartbeatConfig{
			LeaseTTL:            leaseTTL,
			EvictAfter:          evictAfter,
			CheckEvery:          checkEvery,
			ProbeInterval:       probeInterval,
			ProbeTimeout:        probeTimeout,
			ProbeUnhealthyAfter: probeUnhealthyAfter,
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
	// 探测参数：0 值交给 naming 取默认，显式给了才校验（interval=0 且 timeout=0 且 after=0 = 全缺省）
	if c.Heartbeat.ProbeInterval != 0 && c.Heartbeat.ProbeInterval < 100*time.Millisecond {
		return fmt.Errorf("invalid probe-interval %s: must be >= 100ms", c.Heartbeat.ProbeInterval)
	}
	if c.Heartbeat.ProbeTimeout != 0 && c.Heartbeat.ProbeTimeout < 100*time.Millisecond {
		return fmt.Errorf("invalid probe-timeout %s: must be >= 100ms", c.Heartbeat.ProbeTimeout)
	}
	if c.Heartbeat.ProbeUnhealthyAfter < 0 {
		return fmt.Errorf("invalid probe-unhealthy-after %d: must be >= 0", c.Heartbeat.ProbeUnhealthyAfter)
	}
	switch c.TLSMode {
	case "", "off":
		c.TLSMode = "off"
	case "dev", "file":
	default:
		return fmt.Errorf("invalid tls %q: must be off|dev|file", c.TLSMode)
	}
	if c.TLSMode == "file" && (c.TLSCert == "" || c.TLSKey == "") {
		return fmt.Errorf("invalid tls config: tls=file requires --tls-cert and --tls-key")
	}
	if c.RateLimit < 0 {
		return fmt.Errorf("invalid rate-limit %d: must be >= 0", c.RateLimit)
	}
	if c.RateBurst < 0 {
		return fmt.Errorf("invalid rate-burst %d: must be >= 0", c.RateBurst)
	}
	// 集群：空 = 单机；非空 = 3 或 5 个 "name=host:port"，--node 必须在成员表内
	if n := len(c.Cluster); n != 0 {
		if n != 3 && n != 5 {
			return fmt.Errorf("invalid cluster size %d: must be 3 or 5 peers", n)
		}
		names := map[string]bool{}
		addrs := map[string]bool{}
		for _, entry := range c.Cluster {
			name, addr, ok := strings.Cut(entry, "=")
			if !ok || name == "" || addr == "" {
				return fmt.Errorf("invalid cluster entry %q: must be name=host:port", entry)
			}
			if names[name] {
				return fmt.Errorf("duplicate cluster name %q", name)
			}
			if addrs[addr] {
				return fmt.Errorf("duplicate cluster addr %q", addr)
			}
			names[name] = true
			addrs[addr] = true
		}
		if !names[c.NodeID] {
			return fmt.Errorf("invalid node %q: must be a cluster member of %v", c.NodeID, c.Cluster)
		}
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
