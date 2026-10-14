package configsvc

import (
	"context"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/zelinw/mini-nacos/internal/consensus"
	"github.com/zelinw/mini-nacos/internal/consensus/standalone"
	"github.com/zelinw/mini-nacos/internal/storage"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// newBound 构造接好 standalone（临时目录）的 Service，模拟生产装配。
func newBound(t *testing.T) (*Service, *standalone.Standalone) {
	t.Helper()
	dir := t.TempDir()
	store, err := storage.OpenLogStore(dir, dir+"_snap", "always", time.Millisecond)
	require.NoError(t, err)
	svc := New(discardLogger())
	cons, err := standalone.New("test", store, svc)
	require.NoError(t, err)
	svc.BindConsensus(cons)
	t.Cleanup(func() { _ = cons.Close() })
	return svc, cons
}

func eventually(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}

// TestConfigApply_Matrix §5.2 幂等矩阵：插入/同 md5 no-op/覆盖/删除，事件数与矩阵一致。
func TestConfigApply_Matrix(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()

	var mu sync.Mutex
	events := 0
	svc.Subscribe(func(ConfigChangedEvent) { mu.Lock(); events++; mu.Unlock() })

	pub := func(content string) {
		require.NoError(t, svc.Publish(ctx, PublishInput{
			Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml",
			Content: content, Format: "yaml",
		}))
	}

	pub("v1")
	_, err := svc.Get("public", "DEFAULT_GROUP", "app.yaml")
	require.NoError(t, err)

	pub("v1") // 同 digest：no-op，不发事件
	cfg, _ := svc.Get("public", "DEFAULT_GROUP", "app.yaml")
	require.Equal(t, digestHex("v1"), cfg.Digest)

	pub("v2") // digest 变化：覆盖 + 事件
	cfg, _ = svc.Get("public", "DEFAULT_GROUP", "app.yaml")
	require.Equal(t, digestHex("v2"), cfg.Digest)

	key := Key{Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml"}
	require.NoError(t, svc.Delete(ctx, key))
	require.ErrorIs(t, svc.Delete(ctx, key), ErrConfigNotFound) // 再删：404
	_, err = svc.Get("public", "DEFAULT_GROUP", "app.yaml")
	require.ErrorIs(t, err, ErrConfigNotFound)

	eventually(t, time.Second, "event count reaches 3", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return events == 3
	})
	time.Sleep(80 * time.Millisecond)
	mu.Lock()
	require.Equal(t, 3, events, "insert + overwrite + delete；同 digest 重复发布不得发事件")
	mu.Unlock()
}

func TestConfigSvc_UnknownCommand(t *testing.T) {
	svc, _ := newBound(t)
	err := svc.Apply(consensus.Command{Type: "Register"}) // 属于 naming 的命令族
	require.ErrorContains(t, err, "unknown command type")
}

// TestConfigSvc_Recover 同目录重建：配置经 WAL 重放恢复一致，且重放期间事件被抑制。
func TestConfigSvc_Recover(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "wal")
	store1, err := storage.OpenLogStore(dir, filepath.Join(root, "snap"), "always", time.Millisecond)
	require.NoError(t, err)
	svc1 := New(discardLogger())
	cons1, err := standalone.New("t", store1, svc1)
	require.NoError(t, err)
	svc1.BindConsensus(cons1)

	var mu sync.Mutex
	events := 0
	svc1.Subscribe(func(ConfigChangedEvent) { mu.Lock(); events++; mu.Unlock() })

	require.NoError(t, svc1.Publish(context.Background(), PublishInput{
		Namespace: "public", Group: "DEFAULT_GROUP", DataID: "a.yaml", Content: "x", Format: "yaml",
	}))
	require.NoError(t, svc1.Publish(context.Background(), PublishInput{
		Namespace: "public", Group: "DEFAULT_GROUP", DataID: "b.txt", Content: "y",
	}))
	require.NoError(t, cons1.Close())

	// 重启
	store2, err := storage.OpenLogStore(dir, filepath.Join(root, "snap"), "always", time.Millisecond)
	require.NoError(t, err)
	svc2 := New(discardLogger())
	_, err = standalone.New("t", store2, svc2) // 构造即恢复
	require.NoError(t, err)

	cfg, err := svc2.Get("public", "DEFAULT_GROUP", "a.yaml")
	require.NoError(t, err)
	require.Equal(t, "x", cfg.Content)
	_, err = svc2.Get("public", "DEFAULT_GROUP", "b.txt")
	require.NoError(t, err)

	mu.Lock()
	require.Equal(t, 2, events) // 只有第一段存活期发布（重放段无订阅者亦无事件）
	mu.Unlock()
}

// TestConfigSvc_List 分页与排序。
func TestConfigSvc_List(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	for _, id := range []string{"c", "a", "b"} {
		require.NoError(t, svc.Publish(ctx, PublishInput{
			Namespace: "public", Group: "DEFAULT_GROUP", DataID: id, Content: "v",
		}))
	}
	keys, total := svc.List("public", 0, 0)
	require.Equal(t, 3, total)
	require.Equal(t, []string{"a", "b", "c"}, []string{keys[0].DataID, keys[1].DataID, keys[2].DataID})

	paged, _ := svc.List("public", 1, 1)
	require.Len(t, paged, 1)
	require.Equal(t, "b", paged[0].DataID)
}
