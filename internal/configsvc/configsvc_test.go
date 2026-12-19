package configsvc

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/consensus/standalone"
	"github.com/trackz11/mini-nacos/internal/storage"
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

// TestConfigSvc_History 历史记录：仅真实变更记历史（no-op 不记），返回新→旧排序。
func TestConfigSvc_History(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	key := Key{Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml"}

	// 无配置且无历史：404
	_, err := svc.History(key.Namespace, key.Group, key.DataID)
	require.ErrorIs(t, err, ErrConfigNotFound)

	pub := func(content string) {
		require.NoError(t, svc.Publish(ctx, PublishInput{
			Namespace: key.Namespace, Group: key.Group, DataID: key.DataID,
			Content: content, Format: "yaml",
		}))
	}
	pub("v1")
	pub("v2")
	pub("v3")
	pub("v3") // 同 digest：no-op，不记历史

	hist, err := svc.History(key.Namespace, key.Group, key.DataID)
	require.NoError(t, err)
	require.Len(t, hist, 3)
	require.Equal(t, uint64(3), hist[0].Version) // 新→旧
	require.Equal(t, uint64(2), hist[1].Version)
	require.Equal(t, uint64(1), hist[2].Version)
	require.Equal(t, "v3", hist[0].Content)
	require.Equal(t, "v1", hist[2].Content)
	for _, e := range hist {
		require.Equal(t, "publish", e.Type)
		require.Equal(t, digestHex(e.Content), e.Digest)
		require.False(t, e.UpdatedAt.IsZero())
	}
}

// TestConfigSvc_Rollback 删除后回滚：delete 条目不可作目标，回滚 = 一次普通发布旧内容。
func TestConfigSvc_Rollback(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	key := Key{Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml"}
	pub := func(content string) {
		require.NoError(t, svc.Publish(ctx, PublishInput{
			Namespace: key.Namespace, Group: key.Group, DataID: key.DataID,
			Content: content, Format: "yaml",
		}))
	}
	pub("v1")
	pub("v2")
	require.NoError(t, svc.Delete(ctx, key))

	hist, err := svc.History(key.Namespace, key.Group, key.DataID)
	require.NoError(t, err)
	require.Len(t, hist, 3)
	require.Equal(t, "delete", hist[0].Type) // 最新一条是删除
	require.Equal(t, uint64(3), hist[0].Version)

	// 回滚到 v1：内容恢复，历史新增一条 publish（version=4）
	require.NoError(t, svc.Rollback(ctx, key, 1))
	cfg, err := svc.Get(key.Namespace, key.Group, key.DataID)
	require.NoError(t, err)
	require.Equal(t, "v1", cfg.Content)
	hist, err = svc.History(key.Namespace, key.Group, key.DataID)
	require.NoError(t, err)
	require.Len(t, hist, 4)
	require.Equal(t, uint64(4), hist[0].Version)
	require.Equal(t, "publish", hist[0].Type)
	require.Equal(t, "v1", hist[0].Content)
}

// TestConfigSvc_Rollback_Errors 非法回滚目标：未知版本、delete 条目。
func TestConfigSvc_Rollback_Errors(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	key := Key{Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml"}
	require.NoError(t, svc.Publish(ctx, PublishInput{
		Namespace: key.Namespace, Group: key.Group, DataID: key.DataID, Content: "v1",
	}))
	require.NoError(t, svc.Delete(ctx, key)) // 历史版本 2 为 delete

	require.ErrorIs(t, svc.Rollback(ctx, key, 99), ErrHistoryNotFound)
	require.ErrorIs(t, svc.Rollback(ctx, key, 2), ErrInvalidRollbackTarget)
}

// TestConfigSvc_SnapshotHistory 快照往返：history 与 histVersion 保留，恢复后版本号延续。
func TestConfigSvc_SnapshotHistory(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	pub := func(dataID, content string) {
		require.NoError(t, svc.Publish(ctx, PublishInput{
			Namespace: "public", Group: "DEFAULT_GROUP", DataID: dataID,
			Content: content, Format: "yaml",
		}))
	}
	pub("a.yaml", "a1")
	pub("a.yaml", "a2")
	pub("b.yaml", "b1") // 全局历史版本号到 3

	data, err := svc.SnapshotData()
	require.NoError(t, err)

	svc2, _ := newBound(t)
	require.NoError(t, svc2.RestoreData(data))
	require.Equal(t, 2, svc2.Count())

	hist, err := svc2.History("public", "DEFAULT_GROUP", "a.yaml")
	require.NoError(t, err)
	require.Len(t, hist, 2)
	require.Equal(t, uint64(2), hist[0].Version)
	require.Equal(t, "a2", hist[0].Content)

	// 恢复后新发布：版本号 = 恢复前最大 +1
	require.NoError(t, svc2.Publish(ctx, PublishInput{
		Namespace: "public", Group: "DEFAULT_GROUP", DataID: "a.yaml", Content: "a3", Format: "yaml",
	}))
	hist, err = svc2.History("public", "DEFAULT_GROUP", "a.yaml")
	require.NoError(t, err)
	require.Len(t, hist, 3)
	require.Equal(t, uint64(4), hist[0].Version)
	require.Equal(t, "a3", hist[0].Content)
}

// TestConfigSvc_RestoreLegacySnapshot 旧格式（纯 []Config 数组）兼容：恢复成功、无历史。
func TestConfigSvc_RestoreLegacySnapshot(t *testing.T) {
	svc := New(discardLogger())
	legacy := []Config{
		{Namespace: "public", Group: "DEFAULT_GROUP", DataID: "a.yaml", Content: "a", Digest: digestHex("a")},
		{Namespace: "public", Group: "DEFAULT_GROUP", DataID: "b.yaml", Content: "b", Digest: digestHex("b")},
	}
	data, err := json.Marshal(legacy)
	require.NoError(t, err)
	require.NoError(t, svc.RestoreData(data))
	require.Equal(t, 2, svc.Count())
	require.Empty(t, svc.history) // 旧格式不含历史

	hist, err := svc.History("public", "DEFAULT_GROUP", "a.yaml")
	require.NoError(t, err) // 配置存在：空历史而非 404
	require.Empty(t, hist)
}

// TestConfigSvc_HistoryCap 每个 Key 的历史上限：超出裁掉最旧。
func TestConfigSvc_HistoryCap(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	for i := 0; i < maxHistoryPerKey+5; i++ {
		require.NoError(t, svc.Publish(ctx, PublishInput{
			Namespace: "public", Group: "DEFAULT_GROUP", DataID: "app.yaml",
			Content: fmt.Sprintf("v%d", i),
		}))
	}
	hist, err := svc.History("public", "DEFAULT_GROUP", "app.yaml")
	require.NoError(t, err)
	require.Len(t, hist, maxHistoryPerKey)
	require.Equal(t, uint64(maxHistoryPerKey+5), hist[0].Version) // 最新
	require.Equal(t, uint64(6), hist[len(hist)-1].Version)        // 最旧 5 条被裁
}
