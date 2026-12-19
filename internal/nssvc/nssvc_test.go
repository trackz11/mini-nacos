package nssvc

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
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

// find 在 List 结果中按 ID 取记录（测试辅助）。
func find(t *testing.T, svc *Service, id string) Namespace {
	t.Helper()
	for _, ns := range svc.List() {
		if ns.ID == id {
			return ns
		}
	}
	t.Fatalf("namespace %q not found", id)
	return Namespace{}
}

// TestNs_CreateList §1：Propose 路径创建 → List 按 ID 升序、字段保真；Count 只计显式记录。
func TestNs_CreateList(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()

	require.NoError(t, svc.Create(ctx, Namespace{ID: "beta", Name: "Beta", Description: "第二个"}))
	require.NoError(t, svc.Create(ctx, Namespace{ID: "alpha", Name: "Alpha", Description: "第一个"}))
	require.Equal(t, 2, svc.Count())

	list := svc.List()
	require.Len(t, list, 2)
	require.Equal(t, "alpha", list[0].ID, "须按 ID 升序")
	require.Equal(t, "beta", list[1].ID)
	require.Equal(t, "Alpha", list[0].Name)
	require.Equal(t, "第一个", list[0].Description)
	require.False(t, list[0].CreatedAt.IsZero(), "CreatedAt 由 Create 生成")

	// List 返回拷贝：篡改返回值不影响现态
	list[0].Name = "tampered"
	require.Equal(t, "Alpha", find(t, svc, "alpha").Name)
}

// TestNs_CreateUpdateIdempotent：同 ID 不同 Name/Description → 覆盖且 CreatedAt 保持首次值；
// Name/Description 全同再 Create → 快照字节不变（no-op）。
func TestNs_CreateUpdateIdempotent(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()

	require.NoError(t, svc.Create(ctx, Namespace{ID: "dev", Name: "v1", Description: "d1"}))
	first := find(t, svc, "dev")

	// 同 ID 不同 Name → 覆盖，CreatedAt 不变
	require.NoError(t, svc.Create(ctx, Namespace{ID: "dev", Name: "v2", Description: "d1"}))
	second := find(t, svc, "dev")
	require.Equal(t, "v2", second.Name)
	require.Equal(t, first.CreatedAt, second.CreatedAt, "CreatedAt 保持首次值")
	require.Equal(t, 1, svc.Count())

	// 同 Name 同 Description 再 Create → no-op（快照字节稳定）
	snap, err := svc.SnapshotData()
	require.NoError(t, err)
	require.NoError(t, svc.Create(ctx, Namespace{ID: "dev", Name: "v2", Description: "d1"}))
	snap2, err := svc.SnapshotData()
	require.NoError(t, err)
	require.True(t, bytes.Equal(snap, snap2), "全同 Create 必须是字节级 no-op")
	require.Len(t, svc.List(), 1)
}

// TestNs_DeleteAndValidation：存在删除；不存在/public/非法 ID 的错误分支；非法入参不进日志。
func TestNs_DeleteAndValidation(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()

	require.NoError(t, svc.Create(ctx, Namespace{ID: "dev", Name: "Dev"}))
	require.NoError(t, svc.Delete(ctx, "dev"))
	require.Equal(t, 0, svc.Count())
	require.False(t, svc.Exists("dev"))

	// 不存在 → ErrNamespaceNotFound（不进日志）
	require.ErrorIs(t, svc.Delete(ctx, "ghost"), ErrNamespaceNotFound)
	// public 不可创建也不可删除
	require.ErrorIs(t, svc.Delete(ctx, "public"), ErrImplicitNamespace)
	require.ErrorIs(t, svc.Create(ctx, Namespace{ID: "public", Name: "Public"}), ErrImplicitNamespace)
	// 非法 ID：字符集/空串/超长，错误消息含字段名 id
	require.ErrorContains(t, svc.Create(ctx, Namespace{ID: "bad id!", Name: "x"}), "id")
	require.ErrorContains(t, svc.Create(ctx, Namespace{ID: "", Name: "x"}), "id")
	require.ErrorContains(t, svc.Create(ctx, Namespace{ID: strings.Repeat("x", 65), Name: "x"}), "id")
	// 合法上界：64 字符可通过
	require.NoError(t, svc.Create(ctx, Namespace{ID: strings.Repeat("x", 64), Name: "x"}))
	require.Equal(t, 1, svc.Count(), "非法入参不得进入日志")
}

// TestNs_Exists：public 恒真；显式记录创建后真、删除后假；未知恒假。
func TestNs_Exists(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()

	require.True(t, svc.Exists("public"), "隐式 public 恒存在")
	require.False(t, svc.Exists("dev"))
	require.NoError(t, svc.Create(ctx, Namespace{ID: "dev", Name: "Dev"}))
	require.True(t, svc.Exists("dev"))
	require.NoError(t, svc.Delete(ctx, "dev"))
	require.False(t, svc.Exists("dev"))
	require.True(t, svc.Exists("public"), "删除显式记录后 public 仍恒真")
}

// TestNs_ApplyIdempotentMatrix：不经 Propose 直接驱动 Apply，逐格验证幂等矩阵。
func TestNs_ApplyIdempotentMatrix(t *testing.T) {
	svc := New(discardLogger())
	t0 := time.Unix(1700000000, 0).UTC()
	t1 := t0.Add(time.Minute)

	mkCreate := func(id, name, desc string, at time.Time) consensus.Command {
		cmd, err := consensus.NewCommand(consensus.CmdCreateNamespace, CreateNamespacePayload{
			Namespace: Namespace{ID: id, Name: name, Description: desc, CreatedAt: at},
		})
		require.NoError(t, err)
		return cmd
	}
	mkDelete := func(id string) consensus.Command {
		cmd, err := consensus.NewCommand(consensus.CmdDeleteNamespace, DeleteNamespacePayload{ID: id})
		require.NoError(t, err)
		return cmd
	}

	// 不存在 → 插入
	require.NoError(t, svc.Apply(mkCreate("dev", "a", "x", t0)))
	ns := find(t, svc, "dev")
	require.Equal(t, "a", ns.Name)
	require.Equal(t, t0, ns.CreatedAt)

	// 已存在且 Name/Description 全同 → no-op（快照字节稳定）
	snap, err := svc.SnapshotData()
	require.NoError(t, err)
	require.NoError(t, svc.Apply(mkCreate("dev", "a", "x", t1)))
	snap2, err := svc.SnapshotData()
	require.NoError(t, err)
	require.True(t, bytes.Equal(snap, snap2))

	// 改 Name → 更新，CreatedAt 保持首次值
	require.NoError(t, svc.Apply(mkCreate("dev", "b", "x", t1)))
	ns = find(t, svc, "dev")
	require.Equal(t, "b", ns.Name)
	require.Equal(t, t0, ns.CreatedAt, "CreatedAt 保持首次值")

	// 改 Description → 更新
	require.NoError(t, svc.Apply(mkCreate("dev", "b", "y", t1)))
	ns = find(t, svc, "dev")
	require.Equal(t, "y", ns.Description)
	require.Equal(t, t0, ns.CreatedAt)

	// delete 存在 → 删除；delete 不存在/重复 → no-op
	require.NoError(t, svc.Apply(mkDelete("dev")))
	require.Equal(t, 0, svc.Count())
	require.NoError(t, svc.Apply(mkDelete("dev")))
	require.NoError(t, svc.Apply(mkDelete("ghost")))
	require.Equal(t, 0, svc.Count())

	// 未知命令报错（含属于其他状态机的命令族）
	require.ErrorContains(t, svc.Apply(consensus.Command{Type: "Register"}), "unknown command type")
}

// TestNs_SnapshotRestore：导出按 ID 升序 → 脏目标清空恢复 → 逐字段保真；非法字节报错。
func TestNs_SnapshotRestore(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	require.NoError(t, svc.Create(ctx, Namespace{ID: "b-ns", Name: "B", Description: "bee"}))
	require.NoError(t, svc.Create(ctx, Namespace{ID: "a-ns", Name: "A", Description: "aye"}))

	data, err := svc.SnapshotData()
	require.NoError(t, err)
	var raw []Namespace
	require.NoError(t, json.Unmarshal(data, &raw))
	require.Len(t, raw, 2)
	require.Equal(t, "a-ns", raw[0].ID, "导出须按 ID 升序")
	require.Equal(t, "b-ns", raw[1].ID)
	require.False(t, raw[0].CreatedAt.IsZero())

	// 目标服务先有脏数据，RestoreData 清空后恢复
	target := New(discardLogger())
	require.NoError(t, target.RestoreData([]byte(`[{"id":"trash","name":"x","description":"y","createdAt":"2024-01-01T00:00:00Z"}]`)))
	require.Equal(t, 1, target.Count())
	require.NoError(t, target.RestoreData(data))
	require.Equal(t, 2, target.Count(), "trash 须被清掉")

	for _, id := range []string{"a-ns", "b-ns"} {
		require.True(t, target.Exists(id))
		require.Equal(t, find(t, svc, id), find(t, target, id), "逐字段保真（含 CreatedAt）")
	}

	require.Error(t, target.RestoreData([]byte("{not json")))
}

// TestNs_NotBound：未绑定 consensus 时 Create 报错（同 authsvc 惯例）。
func TestNs_NotBound(t *testing.T) {
	svc := New(discardLogger())
	err := svc.Create(context.Background(), Namespace{ID: "dev", Name: "Dev"})
	require.ErrorContains(t, err, "consensus not bound yet")
	require.Equal(t, 0, svc.Count())
}
