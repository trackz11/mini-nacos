package raft

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/storage"
)

// ---------- 内存传输（同步直连，可模拟节点不可用） ----------

type memTransport struct {
	mu      sync.RWMutex
	nodes   map[string]*Node
	blocked map[string]bool
}

func newMemTransport() *memTransport {
	return &memTransport{nodes: map[string]*Node{}, blocked: map[string]bool{}}
}

func (t *memTransport) register(n *Node) {
	t.mu.Lock()
	defer t.mu.Unlock()
	// 同时按节点 ID 与其地址键注册：生产 httpTransport 以地址为键，测试统一
	t.nodes[n.NodeID()] = n
	t.nodes["mem://"+n.NodeID()] = n
}

func (t *memTransport) block(id string)   { t.mu.Lock(); t.blocked[id] = true; t.mu.Unlock() }
func (t *memTransport) unblock(id string) { t.mu.Lock(); delete(t.blocked, id); t.mu.Unlock() }

func (t *memTransport) call(to string) (*Node, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.blocked[to] {
		return nil, fmt.Errorf("peer %s unavailable", to)
	}
	n, ok := t.nodes[to]
	if !ok {
		return nil, fmt.Errorf("peer %s unknown", to)
	}
	return n, nil
}

func (t *memTransport) RequestVote(_ context.Context, to string, req *VoteRequest) (*VoteResponse, error) {
	n, err := t.call(to)
	if err != nil {
		return nil, err
	}
	return n.HandleVote(req)
}

func (t *memTransport) AppendEntries(_ context.Context, to string, req *AppendRequest) (*AppendResponse, error) {
	n, err := t.call(to)
	if err != nil {
		return nil, err
	}
	return n.HandleAppend(req)
}

func (t *memTransport) InstallSnapshot(_ context.Context, to string, req *SnapshotRequest) (*SnapshotResponse, error) {
	n, err := t.call(to)
	if err != nil {
		return nil, err
	}
	return n.HandleSnapshot(req)
}

// nodeTransport 每节点传输视图：block(id) 表示该节点整体宕机（收发皆断）。
type nodeTransport struct {
	*memTransport
	self string
}

func (t *nodeTransport) RequestVote(ctx context.Context, to string, req *VoteRequest) (*VoteResponse, error) {
	if t.isBlocked(t.self) {
		return nil, fmt.Errorf("node %s is down", t.self)
	}
	return t.memTransport.RequestVote(ctx, to, req)
}

func (t *nodeTransport) AppendEntries(ctx context.Context, to string, req *AppendRequest) (*AppendResponse, error) {
	if t.isBlocked(t.self) {
		return nil, fmt.Errorf("node %s is down", t.self)
	}
	return t.memTransport.AppendEntries(ctx, to, req)
}

func (t *nodeTransport) InstallSnapshot(ctx context.Context, to string, req *SnapshotRequest) (*SnapshotResponse, error) {
	if t.isBlocked(t.self) {
		return nil, fmt.Errorf("node %s is down", t.self)
	}
	return t.memTransport.InstallSnapshot(ctx, to, req)
}

func (t *memTransport) isBlocked(id string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.blocked[id]
}

// ---------- 假状态机（记录命令，支持快照） ----------

type fakeSM struct {
	mu       sync.Mutex
	applied  []consensus.Command
	restores int
}

func (f *fakeSM) Apply(cmd consensus.Command) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = append(f.applied, cmd)
	return nil
}

func (f *fakeSM) snapshotData() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]consensus.Command, len(f.applied))
	copy(out, f.applied)
	b, _ := consensus.NewCommand("Snapshot", out) // 复用 JSON 编码
	return b.Payload
}

func (f *fakeSM) Snapshot() ([]byte, error) { return f.snapshotData(), nil }

func (f *fakeSM) Restore(data []byte) error {
	var cmds []consensus.Command
	if err := consensus.DecodePayload(consensus.Command{Payload: data}, &cmds); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = cmds
	f.restores++
	return nil
}

func (f *fakeSM) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.applied)
}

// ---------- 集群装配 ----------

type cluster struct {
	t      *testing.T
	tp     *memTransport
	nodes  []*Node
	sms    []*fakeSM
	stores []*storage.LogStore
	dirs   []string
}

// fastCfg 测试用快速参数：选举 200~600ms（足够随机差防平票）、心跳 50ms。
func fastCfg(nodeID string, peers map[string]string) Config {
	cfg := DefaultConfig(nodeID, peers)
	cfg.ElectionMin, cfg.ElectionMax = 200*time.Millisecond, 600*time.Millisecond
	cfg.HeartbeatInterval = 50 * time.Millisecond
	return cfg
}

// newCluster 建 N 节点；mod 可覆盖每节点 cfg（如 SnapThreshold）。
func newCluster(t *testing.T, n int, mod func(i int, cfg *Config)) *cluster {
	t.Helper()
	peers := map[string]string{}
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("n%d", i+1)
		peers[ids[i]] = "mem://" + ids[i]
	}
	tp := newMemTransport()
	c := &cluster{t: t, tp: tp}
	for i, id := range ids {
		dir := t.TempDir()
		store, err := storage.OpenLogStore(filepath.Join(dir, "wal"), filepath.Join(dir, "snap"), "always", time.Millisecond)
		require.NoError(t, err)
		sm := &fakeSM{}
		cfg := fastCfg(id, peers)
		if mod != nil {
			mod(i, &cfg)
		}
		node, err := New(cfg, store, sm, sm, &nodeTransport{memTransport: tp, self: id}, nil)
		require.NoError(t, err)
		tp.register(node)
		c.nodes = append(c.nodes, node)
		c.sms = append(c.sms, sm)
		c.stores = append(c.stores, store)
		c.dirs = append(c.dirs, dir)
		t.Cleanup(func() { _ = node.Close() })
	}
	return c
}

func (c *cluster) waitLeader(t *testing.T, exclude map[string]bool, timeout time.Duration) *Node {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leader *Node
		extra := 0
		for _, n := range c.nodes {
			if n.Status().State == string(Leader) && !exclude[n.NodeID()] {
				if leader != nil {
					extra++
				} else {
					leader = n
				}
			}
		}
		if leader != nil && extra == 0 {
			return leader
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no unique leader elected in time")
	return nil
}

func eventually(t *testing.T, timeout time.Duration, msg string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}

func testCmd(t *testing.T, n int) consensus.Command {
	t.Helper()
	cmd, err := consensus.NewCommand(consensus.CmdRegister, map[string]int{"n": n})
	require.NoError(t, err)
	return cmd
}

// ---------- 用例（design-m3 §12） ----------

func TestRaft_ElectLeader(t *testing.T) {
	c := newCluster(t, 3, nil)
	leader := c.waitLeader(t, nil, 5*time.Second)
	require.GreaterOrEqual(t, leader.CurrentTerm(), uint64(1))

	// 全员最终认同同一个 Leader
	leaderID := leader.NodeID()
	for _, node := range c.nodes {
		eventually(t, 3*time.Second, "followers recognize leader "+leaderID, func() bool {
			return node.Status().LeaderID == leaderID
		})
	}
}

func TestRaft_ReplicateAndApply(t *testing.T) {
	c := newCluster(t, 3, nil)
	leader := c.waitLeader(t, nil, 5*time.Second)

	for i := 1; i <= 3; i++ {
		require.NoError(t, leader.Propose(context.Background(), testCmd(t, i)))
	}
	for i, sm := range c.sms {
		i, sm := i, sm
		eventually(t, 3*time.Second, fmt.Sprintf("node %d applies all", i), func() bool {
			return sm.count() >= 3
		})
	}
	// 各节点日志一致
	first := c.stores[0].LastIndex()
	for i := 1; i < len(c.stores); i++ {
		require.Equal(t, first, c.stores[i].LastIndex(), "log must converge")
	}
}

func TestRaft_FollowerProposeRedirect(t *testing.T) {
	c := newCluster(t, 3, nil)
	leader := c.waitLeader(t, nil, 5*time.Second)
	var follower *Node
	for _, n := range c.nodes {
		if n.NodeID() != leader.NodeID() {
			follower = n
			break
		}
	}
	// 等 follower 通过心跳认知到 Leader，重定向地址才有值
	eventually(t, 3*time.Second, "follower learns leader", func() bool {
		return follower.Status().LeaderID == leader.NodeID()
	})
	err := follower.Propose(context.Background(), testCmd(t, 1))
	var nle *consensus.NotLeaderError
	require.ErrorAs(t, err, &nle)
	require.Equal(t, leader.LeaderAddr(), nle.Leader, "redirect should carry leader addr")
}

func TestRaft_KillLeaderReelect(t *testing.T) {
	c := newCluster(t, 3, nil)
	leader := c.waitLeader(t, nil, 5*time.Second)
	require.NoError(t, leader.Propose(context.Background(), testCmd(t, 1)))

	require.NoError(t, leader.Close())
	newLeader := c.waitLeader(t, map[string]bool{leader.NodeID(): true}, 5*time.Second)
	require.NoError(t, newLeader.Propose(context.Background(), testCmd(t, 2)))

	// 旧 Leader 以同目录重启：重放 + 追平
	rebuilt, err := rebuildNode(t, c, indexOf(c, leader), fastCfg(leader.NodeID(), peerMap(3)), c.tp)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rebuilt.Close() })
	sm := c.sms[indexOf(c, leader)]
	eventually(t, 5*time.Second, "rebuilt old leader catches up", func() bool {
		return sm.count() >= 2
	})
}

func TestRaft_LogConflictBacktrack(t *testing.T) {
	// 预置分歧：n1 有 1..3/term1；n2 有 1..2/term1 + 3..4/term2；n3 空。
	pre := func(i int) []storage.Entry {
		switch i {
		case 0:
			return []storage.Entry{
				{Index: 1, Term: 1, Cmd: mustCmd(t, 1)},
				{Index: 2, Term: 1, Cmd: mustCmd(t, 2)},
				{Index: 3, Term: 1, Cmd: mustCmd(t, 3)},
			}
		case 1:
			return []storage.Entry{
				{Index: 1, Term: 1, Cmd: mustCmd(t, 1)},
				{Index: 2, Term: 1, Cmd: mustCmd(t, 2)},
				{Index: 3, Term: 2, Cmd: mustCmd(t, 30)},
				{Index: 4, Term: 2, Cmd: mustCmd(t, 31)},
			}
		default:
			return nil
		}
	}
	c := newClusterWithPreloaded(t, 3, pre)
	leader := c.waitLeader(t, nil, 5*time.Second)
	require.NoError(t, leader.Propose(context.Background(), mustCmd(t, 99)))

	// 全员日志收敛为同一序列
	want := c.stores[indexOf(c, leader)]
	for i := range c.nodes {
		i := i
		eventually(t, 5*time.Second, fmt.Sprintf("node %d log converges", i), func() bool {
			return c.stores[i].LastIndex() == want.LastIndex()
		})
		a, _ := c.stores[i].Entries(1, c.stores[i].LastIndex()+1)
		b, _ := want.Entries(1, want.LastIndex()+1)
		require.Equal(t, b, a)
	}
}

func TestRaft_SnapshotAndRestore(t *testing.T) {
	c := newCluster(t, 3, func(i int, cfg *Config) { cfg.SnapThreshold = 3 })
	leader := c.waitLeader(t, nil, 5*time.Second)
	for i := 1; i <= 4; i++ {
		require.NoError(t, leader.Propose(context.Background(), testCmd(t, i)))
	}
	eventually(t, 5*time.Second, "leader takes snapshot", func() bool {
		return leader.Status().SnapIndex >= 3
	})

	// 同目录重启 Leader 节点：快照 + 增量重放恢复全部命令
	idx := indexOf(c, leader)
	before := c.sms[idx].count()
	rebuilt, err := rebuildNode(t, c, idx, fastCfg(leader.NodeID(), peerMap(3)), c.tp)
	require.NoError(t, err)
	t.Cleanup(func() { _ = rebuilt.Close() })
	require.GreaterOrEqual(t, c.sms[idx].count(), before, "commands survive restart via snapshot+replay")
}

func TestRaft_InstallSnapshot(t *testing.T) {
	c := newCluster(t, 3, func(i int, cfg *Config) { cfg.SnapThreshold = 3 })
	// n3 一直不可用，期间写入并触发快照 + 旧段截断
	offline := c.nodes[2]
	c.tp.block(offline.NodeID())
	leader := c.waitLeader(t, map[string]bool{offline.NodeID(): true}, 5*time.Second)
	for i := 1; i <= 5; i++ {
		require.NoError(t, leader.Propose(context.Background(), testCmd(t, i)))
	}
	eventually(t, 5*time.Second, "snapshot compacted", func() bool {
		return leader.Status().SnapIndex >= 3
	})

	// n3 恢复：本地无日志，落后超过快照点 → 收 InstallSnapshot 追平
	c.tp.unblock(offline.NodeID())
	sm := c.sms[2]
	eventually(t, 5*time.Second, "offline node catches up via snapshot", func() bool {
		return sm.count() >= 5 && offline.Status().LastIndex >= 6
	})
	// 日志追平到同一序列（重选主的 Noop 可能使绝对值继续增长，比较相对一致性）
	want := c.stores[indexOf(c, leader)]
	eventually(t, 5*time.Second, "logs converge after snapshot install", func() bool {
		return offline.Status().LastIndex >= want.LastIndex()
	})
}

func TestRaft_ReadIndex(t *testing.T) {
	c := newCluster(t, 3, nil)
	leader := c.waitLeader(t, nil, 5*time.Second)
	require.NoError(t, leader.Propose(context.Background(), testCmd(t, 1)))

	// Leader：ReadIndex 返回确认点位（noop + 已提交命令 ≥ 2），WaitApplied 满足
	idx, err := leader.ReadIndex(context.Background())
	require.NoError(t, err)
	require.GreaterOrEqual(t, idx, uint64(2))
	require.NoError(t, leader.WaitApplied(context.Background(), idx))

	// Follower：拒绝线性一致读（读路径据此退化为本地读）
	var follower *Node
	for _, n := range c.nodes {
		if n.NodeID() != leader.NodeID() {
			follower = n
			break
		}
	}
	_, err = follower.ReadIndex(context.Background())
	require.ErrorIs(t, err, ErrNoLeader)

	// 领导权失效：旧 Leader 被隔离（收发皆断），其余节点选出新 Leader。
	// 无论旧 Leader 是否已自我降级，多数派确认都拿不到 → 必须拒绝。
	oldID := leader.NodeID()
	c.tp.block(oldID)
	newLeader := c.waitLeader(t, map[string]bool{oldID: true}, 5*time.Second)
	require.NotEqual(t, oldID, newLeader.NodeID())
	_, err = leader.ReadIndex(context.Background())
	require.ErrorIs(t, err, ErrNoLeader)
}

// ---------- 装配辅助 ----------

func peerMap(n int) map[string]string {
	m := map[string]string{}
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		m[id] = "mem://" + id
	}
	return m
}

func indexOf(c *cluster, n *Node) int {
	for i, x := range c.nodes {
		if x.NodeID() == n.NodeID() {
			return i
		}
	}
	return -1
}

func mustCmd(t *testing.T, n int) consensus.Command {
	t.Helper()
	cmd, err := consensus.NewCommand(consensus.CmdRegister, map[string]int{"n": n})
	require.NoError(t, err)
	return cmd
}

// newClusterWithPreloaded 预置各节点本地日志后启动（分歧回退用例）。
func newClusterWithPreloaded(t *testing.T, n int, preload func(i int) []storage.Entry) *cluster {
	t.Helper()
	c := newCluster(t, n, nil)
	// 先全部停掉（newCluster 已启动），写入预置日志，再重建
	for i, node := range c.nodes {
		_ = node.Close()
		_ = c.stores[i].Close()
		store, err := storage.OpenLogStore(filepath.Join(c.dirs[i], "wal"), filepath.Join(c.dirs[i], "snap"), "always", time.Millisecond)
		require.NoError(t, err)
		if es := preload(i); len(es) > 0 {
			require.NoError(t, store.AppendEntries(es))
		}
		c.stores[i] = store
	}
	tp := newMemTransport()
	c.tp = tp
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i+1)
		node, err := New(fastCfg(id, peerMap(n)), c.stores[i], c.sms[i], c.sms[i], &nodeTransport{memTransport: tp, self: id}, nil)
		require.NoError(t, err)
		tp.register(node)
		c.nodes[i] = node
		t.Cleanup(func() { _ = node.Close() })
	}
	return c
}

// rebuildNode 以原目录重建第 idx 号节点（复用 cluster 的 sms/stores 槽位）。
func rebuildNode(t *testing.T, c *cluster, idx int, cfg Config, tp *memTransport) (*Node, error) {
	t.Helper()
	_ = c.nodes[idx].Close()
	_ = c.stores[idx].Close()
	store, err := storage.OpenLogStore(filepath.Join(c.dirs[idx], "wal"), filepath.Join(c.dirs[idx], "snap"), "always", time.Millisecond)
	if err != nil {
		return nil, err
	}
	c.stores[idx] = store
	node, err := New(cfg, store, c.sms[idx], c.sms[idx], &nodeTransport{memTransport: tp, self: cfg.NodeID}, nil)
	if err != nil {
		return nil, err
	}
	tp.register(node) // 同名节点直接覆盖旧注册
	return node, nil
}
