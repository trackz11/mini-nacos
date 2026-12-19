package authsvc

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/consensus/standalone"
	"github.com/trackz11/mini-nacos/internal/storage"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

var testSecret = []byte("unit-test-secret")

// newBound 构造接好 standalone（临时目录）的 Service，模拟生产装配。
func newBound(t *testing.T) (*Service, *standalone.Standalone) {
	t.Helper()
	dir := t.TempDir()
	store, err := storage.OpenLogStore(dir, dir+"_snap", "always", time.Millisecond)
	require.NoError(t, err)
	svc := New(testSecret, discardLogger())
	cons, err := standalone.New("test", store, svc)
	require.NoError(t, err)
	svc.BindConsensus(cons)
	t.Cleanup(func() { _ = cons.Close() })
	return svc, cons
}

// TestAuth_UpsertLoginRoles §12：创建 admin/operator/reader → login；错密码/未知用户 401；
// Authenticate 解出正确 Identity；过期 token → ErrTokenExpired；篡改签名/payload → ErrInvalidToken。
func TestAuth_UpsertLoginRoles(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()

	require.NoError(t, svc.Upsert(ctx, "root", "admin", "admin-pass", RoleAdmin, nil))
	require.NoError(t, svc.Upsert(ctx, "root", "op1", "op-pass-1", RoleOperator, []string{"public", "test"}))
	require.NoError(t, svc.Upsert(ctx, "root", "rd1", "rd-pass-1", RoleReader, []string{"public"}))
	require.Equal(t, 3, svc.Count())

	// 入参校验：role 枚举、username 字符集、password 6~64 字节
	require.Error(t, svc.Upsert(ctx, "root", "u1", "123456", "superadmin", nil))
	require.Error(t, svc.Upsert(ctx, "root", "bad name!", "123456", RoleAdmin, nil))
	require.Error(t, svc.Upsert(ctx, "root", "u1", "12345", RoleAdmin, nil))
	require.Error(t, svc.Upsert(ctx, "root", "u1", strings.Repeat("x", 65), RoleAdmin, nil))
	require.Equal(t, 3, svc.Count(), "非法入参不得进入日志")

	// Login 成功，TTL 24h
	token, exp, err := svc.Login("op1", "op-pass-1")
	require.NoError(t, err)
	require.NotEmpty(t, token)
	require.WithinDuration(t, time.Now().Add(tokenTTL), exp, time.Minute)

	// 错密码 / 未知用户：同一哨兵
	_, _, err = svc.Login("op1", "wrong-pass")
	require.ErrorIs(t, err, ErrInvalidCredentials)
	_, _, err = svc.Login("ghost", "whatever")
	require.ErrorIs(t, err, ErrInvalidCredentials)

	// Authenticate 解出正确 Identity（Jti/Iat 属签发随机量，逐字段断言）
	id, err := svc.Authenticate(token)
	require.NoError(t, err)
	require.Equal(t, "op1", id.Username)
	require.Equal(t, RoleOperator, id.Role)
	require.Equal(t, []string{"public", "test"}, id.Namespaces)
	require.NotEmpty(t, id.Jti, "M8 起签发的 token 必须携带 jti")
	require.NotZero(t, id.Iat)

	// admin（namespaces 为 nil）可登录
	adminToken, _, err := svc.Login("admin", "admin-pass")
	require.NoError(t, err)
	adminID, err := svc.Authenticate(adminToken)
	require.NoError(t, err)
	require.Equal(t, "admin", adminID.Username)
	require.Equal(t, RoleAdmin, adminID.Role)
	require.Empty(t, adminID.Namespaces)

	// 过期 token：手工构造 exp 在过去的 claims，用同一 secret 签名
	expired := svc.signClaims(jwtClaims{
		Sub: "op1", Role: RoleOperator, Nss: []string{"public"},
		Iat: time.Now().Add(-25 * time.Hour).Unix(), Exp: time.Now().Add(-time.Hour).Unix(),
	})
	_, err = svc.Authenticate(expired)
	require.ErrorIs(t, err, ErrTokenExpired)

	// 篡改签名（确定性地改签名段首字符）→ ErrInvalidToken
	parts := strings.Split(token, ".")
	sig := []byte(parts[2])
	if sig[0] == 'A' {
		sig[0] = 'B'
	} else {
		sig[0] = 'A'
	}
	_, err = svc.Authenticate(parts[0] + "." + parts[1] + "." + string(sig))
	require.ErrorIs(t, err, ErrInvalidToken)

	// 换 payload 不换签名（越权伪造 admin）→ ErrInvalidToken
	forgedClaims, err := json.Marshal(jwtClaims{Sub: "op1", Role: RoleAdmin, Nss: []string{}, Iat: 1, Exp: 99999999999})
	require.NoError(t, err)
	_, err = svc.Authenticate(parts[0] + "." + b64.EncodeToString(forgedClaims) + "." + parts[2])
	require.ErrorIs(t, err, ErrInvalidToken)

	// 格式坏 token
	_, err = svc.Authenticate("not-a-token")
	require.ErrorIs(t, err, ErrInvalidToken)

	// List 不泄露 hash 且按 username 排序；Get 含 hash（Login 依赖）
	users := svc.List()
	require.Len(t, users, 3)
	require.Equal(t, []string{"admin", "op1", "rd1"}, []string{users[0].Username, users[1].Username, users[2].Username})
	for _, u := range users {
		require.Empty(t, u.PasswordHash)
	}
	got, ok := svc.Get("op1")
	require.True(t, ok)
	require.NotEmpty(t, got.PasswordHash)
}

// TestAuth_AuthorizeMatrix §6.2 权限矩阵：3 角色 × 3 动作 × 命中/越界 namespace，表驱动。
func TestAuth_AuthorizeMatrix(t *testing.T) {
	svc := New(testSecret, discardLogger())
	ident := func(role string, nss ...string) Identity {
		return Identity{Username: "u", Role: role, Namespaces: nss}
	}
	op := ident(RoleOperator, "public")
	rd := ident(RoleReader, "public")
	ad := ident(RoleAdmin)

	cases := []struct {
		name  string
		id    Identity
		act   Action
		ns    string
		allow bool
	}{
		// admin：全通过（含用户管理，namespace 无关）
		{"admin/read", ad, ActionRead, "public", true},
		{"admin/read-miss", ad, ActionRead, "other", true},
		{"admin/write", ad, ActionWrite, "public", true},
		{"admin/write-miss", ad, ActionWrite, "other", true},
		{"admin/admin", ad, ActionAdmin, "", true},
		// operator：授权 ns 内 Read/Write；越界拒绝；用户管理一律拒绝
		{"op/read-hit", op, ActionRead, "public", true},
		{"op/write-hit", op, ActionWrite, "public", true},
		{"op/read-miss", op, ActionRead, "other", false},
		{"op/write-miss", op, ActionWrite, "other", false},
		{"op/admin-hit", op, ActionAdmin, "public", false},
		{"op/admin-miss", op, ActionAdmin, "other", false},
		// reader：仅授权 ns 内 Read；Write/Admin 拒绝
		{"rd/read-hit", rd, ActionRead, "public", true},
		{"rd/write-hit", rd, ActionWrite, "public", false},
		{"rd/read-miss", rd, ActionRead, "other", false},
		{"rd/admin", rd, ActionAdmin, "public", false},
		// 未知角色一律拒绝
		{"ghost/read", ident("ghost"), ActionRead, "public", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.allow, svc.Authorize(tc.id, tc.act, tc.ns))
		})
	}
}

// TestAuth_ApplyIdempotent §6.1 幂等矩阵：Upsert 覆盖、Delete 不存在 no-op、未知命令报错。
func TestAuth_ApplyIdempotent(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()

	require.NoError(t, svc.Upsert(ctx, "root", "alice", "pass-123", RoleReader, []string{"public"}))
	// Upsert 覆盖：同 username 改角色/授权/密码
	require.NoError(t, svc.Upsert(ctx, "root", "alice", "pass-456", RoleOperator, []string{"public", "dev"}))
	u, ok := svc.Get("alice")
	require.True(t, ok)
	require.Equal(t, RoleOperator, u.Role)
	require.Equal(t, []string{"public", "dev"}, u.Namespaces)
	require.Equal(t, 1, svc.Count())
	_, _, err := svc.Login("alice", "pass-123")
	require.ErrorIs(t, err, ErrInvalidCredentials, "旧密码必须失效")
	_, _, err = svc.Login("alice", "pass-456")
	require.NoError(t, err)

	// Delete：不存在 → ErrUserNotFound（不进日志）；存在 → 成功
	require.ErrorIs(t, svc.Delete(ctx, "root", "ghost"), ErrUserNotFound)
	require.NoError(t, svc.Delete(ctx, "root", "alice"))
	require.Equal(t, 0, svc.Count())

	// Apply 层幂等：对不存在的用户重复 Delete 是 no-op（重放安全）
	cmd, err := consensus.NewCommand(consensus.CmdDeleteUser, DeleteUserPayload{Operator: "root", Username: "ghost"})
	require.NoError(t, err)
	require.NoError(t, svc.Apply(cmd))
	require.NoError(t, svc.Apply(cmd))

	// 未知命令报错（含属于其他状态机的命令族）
	require.ErrorContains(t, svc.Apply(consensus.Command{Type: "Register"}), "unknown command type")
}

// TestAuth_Recover 经 standalone 同目录重建：用户表经日志重放恢复一致。
func TestAuth_Recover(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	store1, err := storage.OpenLogStore(dir, dir+"_snap", "always", time.Millisecond)
	require.NoError(t, err)
	svc1 := New(testSecret, discardLogger())
	cons1, err := standalone.New("t", store1, svc1)
	require.NoError(t, err)
	svc1.BindConsensus(cons1)

	require.NoError(t, svc1.Upsert(context.Background(), "root", "admin", "admin-pass", RoleAdmin, nil))
	require.NoError(t, svc1.Upsert(context.Background(), "root", "op1", "op-pass-1", RoleOperator, []string{"public"}))
	require.NoError(t, svc1.Delete(context.Background(), "root", "admin"))
	before, _ := svc1.Get("op1")
	require.NoError(t, cons1.Close())

	// 同目录重建：构造即恢复
	store2, err := storage.OpenLogStore(dir, dir+"_snap", "always", time.Millisecond)
	require.NoError(t, err)
	svc2 := New(testSecret, discardLogger())
	_, err = standalone.New("t", store2, svc2)
	require.NoError(t, err)

	_, ok := svc2.Get("admin")
	require.False(t, ok, "已删除用户不得复活")
	after, ok := svc2.Get("op1")
	require.True(t, ok)
	require.Equal(t, before, after, "hash/role/namespaces 须逐字段一致")
	require.Equal(t, 1, svc2.Count())
	_, _, err = svc2.Login("op1", "op-pass-1")
	require.NoError(t, err, "恢复后 hash 可用")
}

// TestAuth_BootstrapToken §6.3：签发 → 消费 true → 再消费 false；过期/未知无效。
func TestAuth_BootstrapToken(t *testing.T) {
	svc := New(testSecret, discardLogger())

	tok := svc.IssueBootstrapToken()
	require.Len(t, tok, 64) // 32 字节随机 hex
	require.True(t, svc.ConsumeBootstrapToken(tok))
	require.False(t, svc.ConsumeBootstrapToken(tok), "一次性：二次消费必须失败")
	require.False(t, svc.ConsumeBootstrapToken("deadbeef"))

	// 过期 token 无效（直接注入内存态构造过期）
	svc.mu.Lock()
	svc.bootstraps["expired"] = time.Now().Add(-time.Second)
	svc.mu.Unlock()
	require.False(t, svc.ConsumeBootstrapToken("expired"))
	require.False(t, svc.ConsumeBootstrapToken("expired"), "过期消费后同样移除")
}

// TestAuth_SnapshotRestore 快照导出（含 hash）→ 清空 → RestoreData 后一致；非法字节报错。
func TestAuth_SnapshotRestore(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	require.NoError(t, svc.Upsert(ctx, "root", "b-user", "pass-b2", RoleOperator, []string{"public", "dev"}))
	require.NoError(t, svc.Upsert(ctx, "root", "a-user", "pass-a1", RoleAdmin, nil))

	data, err := svc.SnapshotData()
	require.NoError(t, err)

	// 导出按 username 排序、hash 完整保留（M8 v2 对象格式）
	var raw snapshotV2
	require.NoError(t, json.Unmarshal(data, &raw))
	require.Len(t, raw.Users, 2)
	require.Equal(t, "a-user", raw.Users[0].Username)
	require.NotEmpty(t, raw.Users[0].PasswordHash)
	require.NotEmpty(t, raw.Users[1].PasswordHash)

	// 目标服务先有脏数据，RestoreData 清空后恢复
	target := New(testSecret, discardLogger())
	require.NoError(t, target.RestoreData([]byte(`[{"username":"trash","passwordHash":"x","role":"reader","namespaces":["ns"]}]`)))
	require.Equal(t, 1, target.Count())
	require.NoError(t, target.RestoreData(data))
	require.Equal(t, 2, target.Count(), "trash 须被清掉")

	for _, name := range []string{"a-user", "b-user"} {
		want, _ := svc.Get(name)
		got, ok := target.Get(name)
		require.True(t, ok)
		require.Equal(t, want, got)
	}
	_, _, err = target.Login("b-user", "pass-b2")
	require.NoError(t, err, "恢复后 hash 可登录")

	require.Error(t, target.RestoreData([]byte("{not json")))
}

// TestAuth_RevokeToken M8：单 token 黑名单（design-m8 §2.2①）。
func TestAuth_RevokeToken(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	require.NoError(t, svc.Upsert(ctx, "root", "op1", "pass-11", RoleOperator, []string{"public"}))

	token, _, err := svc.Login("op1", "pass-11")
	require.NoError(t, err)
	id, err := svc.Authenticate(token)
	require.NoError(t, err)

	// 他人（非 admin）不可吊销；本人可以
	require.ErrorIs(t, svc.RevokeToken(ctx, Identity{Username: "other", Role: RoleOperator}, token), ErrForbidden)
	require.NoError(t, svc.RevokeToken(ctx, Identity{Username: "op1", Role: RoleOperator}, token))
	_, err = svc.Authenticate(token)
	require.ErrorIs(t, err, ErrTokenRevoked)

	// 重复吊销幂等；admin 可吊销任何人的
	require.NoError(t, svc.RevokeToken(ctx, Identity{Username: "root", Role: RoleAdmin}, token))

	// 新登录不受影响
	token2, _, err := svc.Login("op1", "pass-11")
	require.NoError(t, err)
	_, err = svc.Authenticate(token2)
	require.NoError(t, err)
	require.NotEqual(t, id.Jti, mustJti(t, svc, token2), "两次登录的 jti 必须不同")
}

func mustJti(t *testing.T, svc *Service, token string) string {
	t.Helper()
	id, err := svc.Authenticate(token)
	require.NoError(t, err)
	return id.Jti
}

// TestAuth_DeleteUserRevokes M8：删除用户 → 存量 token 因 iat 水位立即失效；
// 重建用户后新 token 可用、旧 token 仍拒（design-m8 §2.2②）。
func TestAuth_DeleteUserRevokes(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	require.NoError(t, svc.Upsert(ctx, "root", "tmp-user", "pass-22", RoleReader, []string{"public"}))
	oldToken, _, err := svc.Login("tmp-user", "pass-22")
	require.NoError(t, err)

	require.NoError(t, svc.Delete(ctx, "root", "tmp-user"))
	_, err = svc.Authenticate(oldToken)
	require.ErrorIs(t, err, ErrTokenRevoked, "删除用户后存量 token 必须立即失效")

	// 重建：水位清除，新 token 可用；旧 token（iat 早于水位）仍拒
	require.NoError(t, svc.Upsert(ctx, "root", "tmp-user", "pass-33", RoleReader, []string{"public"}))
	newToken, _, err := svc.Login("tmp-user", "pass-33")
	require.NoError(t, err)
	_, err = svc.Authenticate(newToken)
	require.NoError(t, err)
	_, err = svc.Authenticate(oldToken)
	require.ErrorIs(t, err, ErrTokenRevoked)
}

// TestAuth_RevokeSnapshot M8：吊销态随快照 v2 往返；旧数组格式恢复时吊销态清零。
func TestAuth_RevokeSnapshot(t *testing.T) {
	svc, _ := newBound(t)
	ctx := context.Background()
	require.NoError(t, svc.Upsert(ctx, "root", "op1", "pass-11", RoleOperator, []string{"public"}))
	token, _, err := svc.Login("op1", "pass-11")
	require.NoError(t, err)
	require.NoError(t, svc.RevokeToken(ctx, Identity{Username: "root", Role: RoleAdmin}, token))
	require.NoError(t, svc.Upsert(ctx, "root", "gone", "pass-99", RoleReader, nil))
	require.NoError(t, svc.Delete(ctx, "root", "gone"))

	data, err := svc.SnapshotData()
	require.NoError(t, err)

	target := New(testSecret, discardLogger())
	require.NoError(t, target.RestoreData(data))
	_, err = target.Authenticate(token)
	require.ErrorIs(t, err, ErrTokenRevoked, "黑名单须随快照恢复")

	// 旧数组格式（M3~M7）：吊销态清零，用户可恢复
	legacy := []byte(`[{"username":"legacy","passwordHash":"x","role":"reader","namespaces":[]}]`)
	require.NoError(t, target.RestoreData(legacy))
	_, ok := target.Get("legacy")
	require.True(t, ok)
}
