package mininacos

import (
	"context"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/sdk/session"
)

// withContent 返回内容被替换后的快照副本（深拷贝，避免改写共享 slice）。
func withContent(snap session.Snapshot, content string) session.Snapshot {
	out := snap
	out.Configs = append([]session.CachedConfig(nil), snap.Configs...)
	out.Configs[0] = session.CachedConfig{
		Namespace: snap.Configs[0].Namespace, Group: snap.Configs[0].Group,
		DataID: snap.Configs[0].DataID,
		Digest: digestOf(content), Content: content,
	}
	return out
}

// TestFileCacheStore_RoundTrip Save→Load 往返、防抖合并、Close 兜底落盘、0600 权限。
func TestFileCacheStore_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	store := newFileCacheStore(dir)

	snapA := session.Snapshot{
		SavedAt: time.Now().UTC().Truncate(time.Second),
		Configs: []session.CachedConfig{{
			Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml",
			Digest: digestOf("v1"), Content: "v1",
		}},
	}
	store.Save(snapA) // 首次落盘立即生效
	got, ok := store.Load()
	require.True(t, ok)
	require.Equal(t, snapA, got)

	// 防抖窗口内的第二次 Save：合并落盘（文件仍是 A，B 未立即覆盖）
	snapB := withContent(snapA, "v2")
	store.Save(snapB)
	got, ok = store.Load()
	require.True(t, ok)
	require.Equal(t, "v1", got.Configs[0].Content, "防抖窗口内不应立即覆盖")

	// 防抖定时器到点后 B 落盘
	eventually(t, func() bool {
		s, ok := store.Load()
		return ok && len(s.Configs) == 1 && s.Configs[0].Content == "v2"
	})

	// 防抖窗口内的变更由 Close 兜底落盘（不等待定时器）
	snapC := withContent(snapB, "v3")
	store.Save(snapC)
	store.Close()
	got, ok = store.Load()
	require.True(t, ok)
	require.Equal(t, "v3", got.Configs[0].Content)

	// 快照文件权限 0600（design-m8 §1.3）
	fi, err := os.Stat(filepath.Join(dir, failoverFile))
	require.NoError(t, err)
	require.Equal(t, fs.FileMode(0o600), fi.Mode().Perm())
}

// TestFileCacheStore_MissingAndCorrupted 无文件/损坏文件 → Load 返回 false，不 panic。
func TestFileCacheStore_MissingAndCorrupted(t *testing.T) {
	dir := t.TempDir()
	store := newFileCacheStore(dir)

	_, ok := store.Load()
	require.False(t, ok, "无快照文件应返回 false")

	require.NoError(t, os.WriteFile(filepath.Join(dir, failoverFile), []byte(`{"configs":[{}`), 0o600))
	_, ok = store.Load()
	require.False(t, ok, "损坏快照应返回 false 且不 panic")
}

// TestFileCacheStore_ReadOnlyDir 目录只读时 Save 失败仅记日志，不 panic 不阻断。
func TestFileCacheStore_ReadOnlyDir(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root 用户绕过目录权限，无法模拟只读")
	}
	dir := t.TempDir()
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) }) // 先恢复权限，TempDir 清理才能删除
	require.NoError(t, os.Chmod(dir, 0o500))

	store := newFileCacheStore(dir)
	store.Save(session.Snapshot{SavedAt: time.Now().UTC()}) // 写失败仅记日志
	store.Close()
	_, ok := store.Load()
	require.False(t, ok, "只读目录下不应产生快照文件")
}

// TestClient_DegradedStartWithFailoverCache 首连失败 + 容灾开启 → NewClient 成功，
// Listen/Subscribe 立即拿到快照最后已知值（design-m8 §1.4 集成语义的单测版）。
func TestClient_DegradedStartWithFailoverCache(t *testing.T) {
	dir := t.TempDir()
	// 预置「上一进程运行」留下的快照
	seed := newFileCacheStore(dir)
	seed.Save(session.Snapshot{
		SavedAt: time.Now().UTC(),
		Configs: []session.CachedConfig{{
			Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml",
			Digest: digestOf("cached-content"), Content: "cached-content",
		}},
		Services: []session.CachedService{{
			Namespace: "public", ServiceName: "order-svc",
			Instances: []session.Instance{{IP: "10.0.0.1", Port: 8001, Weight: 1, Healthy: true}},
		}},
	})
	seed.Close()

	// 先占一个端口再释放，得到一个确定性的「死地址」
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	deadAddr := l.Addr().String()
	require.NoError(t, l.Close())

	c, err := NewClient(deadAddr, WithFailoverCache(dir),
		WithBackoff(50*time.Millisecond, 200*time.Millisecond))
	require.NoError(t, err, "容灾开启时首连失败应降级启动而非报错")
	defer c.Close()

	// Listen 立即拿到缓存值
	events := make(chan ContentEvent, 8)
	require.NoError(t, c.Config().Listen("public", "DEFAULT_GROUP", "app.yaml", func(e ContentEvent) {
		events <- e
	}))
	select {
	case e := <-events:
		require.True(t, e.FromCache)
		require.Equal(t, "cached-content", e.Content)
		require.Equal(t, digestOf("cached-content"), e.Digest)
	case <-time.After(3 * time.Second):
		t.Fatal("no cached config event")
	}

	// Subscribe 同理：Picker 立即可用，服务端全挂时按最后已知实例返回
	pick, err := c.Naming().Subscribe(context.Background(), "order-svc", nil)
	require.NoError(t, err)
	inst, ok := pick.Pick()
	require.True(t, ok)
	require.Equal(t, "10.0.0.1", inst.IP)
}
