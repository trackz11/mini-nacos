package config

import (
	"testing"
	"time"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// envKeys 覆盖全部 MININACOS_ 变量；置空即视为未设置，保证用例互不干扰。
var envKeys = []string{
	envPort, envDataDir, envNodeID, envCluster, envWALSync,
	envWALSyncMs, envLeaseTTL, envEvictAfter, envCheckEvery, envLogLevel,
}

func newFlagSet(t *testing.T) *pflag.FlagSet {
	t.Helper()
	fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
	RegisterFlags(fs)
	return fs
}

// clearEnv 把所有 env 置空并注册恢复，避免宿主机环境泄漏进测试。
func clearEnv(t *testing.T) {
	t.Helper()
	for _, k := range envKeys {
		t.Setenv(k, "")
	}
}

func TestLoad_Defaults(t *testing.T) {
	clearEnv(t)
	cfg, err := Load(newFlagSet(t))
	require.NoError(t, err)

	assert.Equal(t, 8848, cfg.Port)
	assert.Equal(t, "./data", cfg.DataDir)
	assert.Equal(t, "solo", cfg.NodeID)
	assert.Empty(t, cfg.Cluster)
	assert.Equal(t, "always", cfg.WALSync)
	assert.Equal(t, 200, cfg.WALSyncMs)
	assert.Equal(t, "info", cfg.LogLevel)
	assert.Equal(t, 15*time.Second, cfg.Heartbeat.LeaseTTL)
	assert.Equal(t, 30*time.Second, cfg.Heartbeat.EvictAfter)
	assert.Equal(t, time.Second, cfg.Heartbeat.CheckEvery)
}

func TestLoad_EnvOverride(t *testing.T) {
	clearEnv(t)
	t.Setenv(envPort, "18848")
	t.Setenv(envDataDir, "/tmp/mn-data")
	t.Setenv(envNodeID, "n1")
	t.Setenv(envWALSync, "interval")
	t.Setenv(envWALSyncMs, "500")
	t.Setenv(envLeaseTTL, "150ms")
	t.Setenv(envEvictAfter, "300ms")
	t.Setenv(envCheckEvery, "50ms")
	t.Setenv(envLogLevel, "debug")

	cfg, err := Load(newFlagSet(t))
	require.NoError(t, err)

	assert.Equal(t, 18848, cfg.Port)
	assert.Equal(t, "/tmp/mn-data", cfg.DataDir)
	assert.Equal(t, "n1", cfg.NodeID)
	assert.Equal(t, "interval", cfg.WALSync)
	assert.Equal(t, 500, cfg.WALSyncMs)
	assert.Equal(t, "debug", cfg.LogLevel)
	assert.Equal(t, 150*time.Millisecond, cfg.Heartbeat.LeaseTTL)
	assert.Equal(t, 300*time.Millisecond, cfg.Heartbeat.EvictAfter)
	assert.Equal(t, 50*time.Millisecond, cfg.Heartbeat.CheckEvery)
}

func TestLoad_FlagOverrideWinsOverEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv(envPort, "1234")
	t.Setenv(envLeaseTTL, "150ms")
	t.Setenv(envEvictAfter, "5s")

	fs := newFlagSet(t)
	require.NoError(t, fs.Set("port", "19999"))
	require.NoError(t, fs.Set("lease-ttl", "2s"))

	cfg, err := Load(fs)
	require.NoError(t, err)

	// flag 覆盖 env
	assert.Equal(t, 19999, cfg.Port)
	assert.Equal(t, 2*time.Second, cfg.Heartbeat.LeaseTTL)
	// env 在 flag 未指定处仍然生效
	assert.Equal(t, 5*time.Second, cfg.Heartbeat.EvictAfter)
}

func TestLoad_Invalid(t *testing.T) {
	cases := []struct {
		name    string
		env     map[string]string
		flags   map[string]string
		wantErr string
	}{
		{
			name:    "port too low via flag",
			flags:   map[string]string{"port": "0"},
			wantErr: "port",
		},
		{
			name:    "port too high via env",
			env:     map[string]string{envPort: "70000"},
			wantErr: "port",
		},
		{
			name:    "port not a number",
			flags:   map[string]string{"port": "abc"},
			wantErr: "port",
		},
		{
			name:    "data-dir empty",
			flags:   map[string]string{"data-dir": ""},
			wantErr: "data-dir",
		},
		{
			name:    "wal-sync unknown",
			flags:   map[string]string{"wal-sync": "sometimes"},
			wantErr: "wal-sync",
		},
		{
			name:    "lease-ttl zero",
			flags:   map[string]string{"lease-ttl": "0"},
			wantErr: "lease-ttl",
		},
		{
			name:    "lease-ttl unparsable via env",
			env:     map[string]string{envLeaseTTL: "15"},
			wantErr: "lease-ttl",
		},
		{
			name:    "evict-after below lease-ttl",
			flags:   map[string]string{"lease-ttl": "2s", "evict-after": "1s"},
			wantErr: "evict-after",
		},
		{
			name:    "check-every zero",
			flags:   map[string]string{"check-every": "0"},
			wantErr: "check-every",
		},
		{
			// M3：集群开放但要求 3/5 节点、name=addr 格式、--node 在成员表内
			name:    "cluster wrong size",
			flags:   map[string]string{"cluster": "n1=127.0.0.1:1,n2=127.0.0.1:2"},
			wantErr: "must be 3 or 5 peers",
		},
		{
			name:    "cluster bad entry format",
			flags:   map[string]string{"cluster": "n1=127.0.0.1:1,n2=127.0.0.1:2,n3"},
			wantErr: "must be name=host:port",
		},
		{
			name:    "cluster node not member",
			flags:   map[string]string{"cluster": "n1=127.0.0.1:1,n2=127.0.0.1:2,n3=127.0.0.1:3", "node": "n9"},
			wantErr: "must be a cluster member",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			fs := newFlagSet(t)
			for k, v := range tc.flags {
				require.NoError(t, fs.Set(k, v))
			}

			cfg, err := Load(fs)
			require.Error(t, err)
			assert.Nil(t, cfg)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
