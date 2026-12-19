package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/trackz11/mini-nacos/internal/consensus"
	"github.com/trackz11/mini-nacos/internal/storage"
)

// State Raft 角色。
type State string

const (
	Follower  State = "follower"
	Candidate State = "candidate"
	Leader    State = "leader"
)

// Config 集群与协议参数（design-m3 §4.1）。
type Config struct {
	NodeID            string
	Peers             map[string]string // nodeID → http 地址（含自己）
	ElectionMin       time.Duration     // 默认 1s
	ElectionMax       time.Duration     // 默认 1.5s
	HeartbeatInterval time.Duration     // 默认 500ms
	SnapThreshold     uint64            // 默认 10000
	MaxEntriesPerRPC  int               // 默认 256
}

// DefaultConfig 填充默认参数。
func DefaultConfig(nodeID string, peers map[string]string) Config {
	return Config{
		NodeID:            nodeID,
		Peers:             peers,
		ElectionMin:       1000 * time.Millisecond,
		ElectionMax:       1500 * time.Millisecond,
		HeartbeatInterval: 500 * time.Millisecond,
		SnapThreshold:     10000,
		MaxEntriesPerRPC:  256,
	}
}

// Status /v1/operator/status 的数据源。
type Status struct {
	NodeID      string `json:"nodeId"`
	State       string `json:"state"`
	LeaderID    string `json:"leaderId"`
	Term        uint64 `json:"term"`
	CommitIndex uint64 `json:"commitIndex"`
	LastIndex   uint64 `json:"lastIndex"`
	SnapIndex   uint64 `json:"snapIndex"`
}

// ErrNoLeader 选举尚未完成，暂无 Leader。
var ErrNoLeader = errors.New("no leader yet")

type replayAware interface {
	BeginReplay()
	EndReplay()
}

// Node 教学级 Raft 节点：单互斥锁守护全部状态；RPC 一律在锁外发出。
type Node struct {
	mu    sync.Mutex
	cfg   Config
	store *storage.LogStore
	sm    consensus.StateMachine
	snap  consensus.SnapshotProvider // 可为 nil（禁用快照）
	tp    Transport
	log   *slog.Logger

	state       State
	currentTerm uint64
	votedFor    string
	leaderID    string
	commitIndex uint64
	lastApplied uint64
	snapIndex   uint64 // 已固化进状态机的快照点
	snapTerm    uint64
	snapData    []byte // 缓存最新快照，Leader InstallSnapshot 直接用
	applyGen    uint64 // 快照恢复计数，applier 据此丢弃过期批次

	nextIndex  map[string]uint64
	matchIndex map[string]uint64

	leaderCbs []func(leader bool)

	// 心跳节拍（run 循环内统一驱动）
	lastContact      time.Time
	electionDeadline time.Time
	lastReplicate    time.Time

	commitCh chan struct{} // 提交/应用广播：close+重建

	replicateCh chan struct{}
	stopCh      chan struct{}
	doneCh      chan struct{}
	appliedDone chan struct{}
	stopped     bool
}

// New 构造并启动节点：恢复快照与日志重放（重放抑制事件），随后进入 Follower。
// §4.10 简化：重启后把磁盘日志视为已提交（幂等状态机兜底）。
func New(cfg Config, store *storage.LogStore, sm consensus.StateMachine,
	snap consensus.SnapshotProvider, tp Transport, logger *slog.Logger) (*Node, error) {

	if cfg.ElectionMin == 0 {
		cfg.ElectionMin = 1000 * time.Millisecond
	}
	if cfg.ElectionMax == 0 {
		cfg.ElectionMax = 1500 * time.Millisecond
	}
	if cfg.HeartbeatInterval == 0 {
		cfg.HeartbeatInterval = 500 * time.Millisecond
	}
	if cfg.SnapThreshold == 0 {
		cfg.SnapThreshold = 10000
	}
	if cfg.MaxEntriesPerRPC == 0 {
		cfg.MaxEntriesPerRPC = 256
	}
	if logger == nil {
		logger = slog.Default()
	}
	if _, ok := cfg.Peers[cfg.NodeID]; !ok {
		return nil, fmt.Errorf("raft: node %q not in peers", cfg.NodeID)
	}

	n := &Node{
		cfg:         cfg,
		store:       store,
		sm:          sm,
		snap:        snap,
		tp:          tp,
		log:         logger,
		state:       Follower,
		nextIndex:   map[string]uint64{},
		matchIndex:  map[string]uint64{},
		commitCh:    make(chan struct{}),
		replicateCh: make(chan struct{}, 1),
		stopCh:      make(chan struct{}),
		doneCh:      make(chan struct{}),
		appliedDone: make(chan struct{}),
	}

	// 恢复：快照 → 状态机 Restore → 重放增量日志
	idx, term, data, ok, err := store.LoadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("raft: load snapshot: %w", err)
	}
	if ok {
		if snap != nil {
			if err := snap.Restore(data); err != nil {
				return nil, fmt.Errorf("raft: restore snapshot: %w", err)
			}
		}
		n.snapIndex, n.snapTerm, n.snapData = idx, term, data
	} else if s := store.SnapIndex(); s > 0 {
		n.snapIndex = s // 有快照点但文件缺失（不应发生）：仍按存储记录推进
	}
	if err := n.replayAll(); err != nil {
		return nil, err
	}
	meta := store.Meta()
	n.currentTerm, n.votedFor = meta.CurrentTerm, meta.VotedFor
	n.commitIndex = store.LastIndex()
	n.lastApplied = store.LastIndex()

	go n.run()
	go n.applyLoop()
	return n, nil
}

// replayAll 重放 (snapIndex, LastIndex] 到状态机（抑制事件）。
func (n *Node) replayAll() error {
	entries, err := n.store.Entries(n.snapIndex+1, n.store.LastIndex()+1)
	if err != nil {
		return fmt.Errorf("raft: replay: %w", err)
	}
	if len(entries) == 0 {
		return nil
	}
	if ra, ok := n.sm.(replayAware); ok {
		ra.BeginReplay()
		defer ra.EndReplay()
	}
	for _, e := range entries {
		if err := n.sm.Apply(e.Cmd); err != nil {
			return fmt.Errorf("raft: replay index %d (%s): %w", e.Index, e.Cmd.Type, err)
		}
	}
	return nil
}

// ---------- 对外接口 ----------

// Propose 实现 consensus.Consensus：仅 Leader 受理；等待提交并应用后返回。
func (n *Node) Propose(ctx context.Context, cmd consensus.Command) error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return errors.New("raft: node closed")
	}
	if n.state != Leader {
		leader := ""
		if n.leaderID != "" {
			leader = n.cfg.Peers[n.leaderID]
		}
		n.mu.Unlock()
		return &consensus.NotLeaderError{Leader: leader}
	}
	entry := storage.Entry{Index: n.store.LastIndex() + 1, Term: n.currentTerm, Cmd: cmd}
	if err := n.store.AppendEntries([]storage.Entry{entry}); err != nil {
		n.mu.Unlock()
		return err
	}
	index, term := entry.Index, entry.Term
	n.signalReplicateLocked()

	watchdog := n.cfg.HeartbeatInterval + 2*time.Second
	for {
		if n.stopped || n.state != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return &consensus.NotLeaderError{Leader: n.LeaderAddr()}
		}
		if n.lastApplied >= index {
			n.mu.Unlock()
			return nil
		}
		ch := n.commitCh
		n.mu.Unlock()
		select {
		case <-ch:
		case <-time.After(watchdog):
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stopCh:
			return errors.New("raft: node closed")
		}
		n.mu.Lock()
	}
}

// LeaderAddr 返回已知 Leader 的地址；未知返回空串（server 层据此 503）。
func (n *Node) LeaderAddr() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.leaderID == "" {
		return ""
	}
	return n.cfg.Peers[n.leaderID]
}

// IsLeader 本节点是否为 Leader。
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.state == Leader
}

// NodeID 本节点 ID。
func (n *Node) NodeID() string { return n.cfg.NodeID }

// Status 集群状态快照。
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		NodeID: n.cfg.NodeID, State: string(n.state), LeaderID: n.leaderID,
		Term: n.currentTerm, CommitIndex: n.commitIndex, LastIndex: n.store.LastIndex(),
		SnapIndex: n.snapIndex,
	}
}

// StatusSnapshot 实现 server.ClusterInfo（/v1/operator/status 直接序列化）。
func (n *Node) StatusSnapshot() any { return n.Status() }

// AppliedIndex 状态机已应用点位（metrics 采集用）。
func (n *Node) AppliedIndex() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.lastApplied
}

// readIndexRPCTimeout 单轮心跳确认的 RPC 上限；超时按确认失败处理（退化为本地读）。
const readIndexRPCTimeout = time.Second

// ReadIndex 线性一致读（M4，design-m4 §4）：Leader 记录当前 commitIndex，向全部
// peer 发一轮空 AppendEntries 确认本任期领导权仍然有效，返回确认时刻的点位；
// 调用方等到 applied ≥ 该值后再读本地状态即得线性一致视图。
// 确认标准是多数派响应的 Term 与本任期一致——接受任期即认可领导权，日志落后
// 导致的 Success=false 不影响正确性（这正是 ReadIndex 与日志复制解耦之处）。
// 非 Leader / 多数派未确认 / 节点已关闭 → ErrNoLeader，由调用方退化为本地读。
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return 0, errors.New("raft: node closed")
	}
	if n.state != Leader {
		n.mu.Unlock()
		return 0, ErrNoLeader
	}
	req := &AppendRequest{
		Term: n.currentTerm, LeaderID: n.cfg.NodeID,
		PrevLogIndex: n.store.LastIndex(), PrevLogTerm: n.store.LastTerm(),
		LeaderCommit: n.commitIndex,
	}
	idx := n.commitIndex
	majority := len(n.cfg.Peers)/2 + 1
	peers := make([]string, 0, len(n.cfg.Peers))
	for id, addr := range n.cfg.Peers {
		if id != n.cfg.NodeID {
			peers = append(peers, addr)
		}
	}
	n.mu.Unlock()

	cctx, cancel := context.WithTimeout(ctx, readIndexRPCTimeout)
	defer cancel()

	acks := 1 // 自己
	var ackMu sync.Mutex
	var wg sync.WaitGroup
	for _, addr := range peers {
		wg.Add(1)
		go func(a string) {
			defer wg.Done()
			resp, err := n.tp.AppendEntries(cctx, a, req)
			if err != nil {
				return // 单个 peer 失败不致命：多数派确认即可
			}
			if resp.Term > req.Term {
				n.mu.Lock()
				n.stepDownLocked(resp.Term) // 出现更高任期：领导权失效
				n.mu.Unlock()
				return
			}
			if resp.Term == req.Term {
				ackMu.Lock()
				acks++
				ackMu.Unlock()
			}
		}(addr)
	}
	wg.Wait()
	if acks < majority {
		return 0, ErrNoLeader
	}
	return idx, nil
}

// WaitApplied 阻塞直到 lastApplied ≥ index（复用 commitCh 广播）。
func (n *Node) WaitApplied(ctx context.Context, index uint64) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	for {
		if n.stopped {
			return errors.New("raft: node closed")
		}
		if n.lastApplied >= index {
			return nil
		}
		ch := n.commitCh
		n.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stopCh:
			return errors.New("raft: node closed")
		}
		n.mu.Lock()
	}
}

// OnLeaderChange 注册领导权变更回调（异步执行；bootstrap 挂巡检启停与 lease 接管）。
func (n *Node) OnLeaderChange(fn func(leader bool)) {
	n.mu.Lock()
	n.leaderCbs = append(n.leaderCbs, fn)
	n.mu.Unlock()
}

// Close 停止节点并关闭存储。
func (n *Node) Close() error {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil
	}
	n.stopped = true
	close(n.stopCh)
	n.broadcastLocked()
	n.mu.Unlock()

	<-n.doneCh
	<-n.appliedDone
	return n.store.Close()
}

// CurrentTerm 返回当前任期（测试用）。
func (n *Node) CurrentTerm() uint64 {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

// ---------- 主循环 ----------

const tickInterval = 50 * time.Millisecond

func (n *Node) run() {
	defer close(n.doneCh)
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	now := time.Now()
	n.mu.Lock()
	n.lastContact = now
	n.electionDeadline = n.electionTimeoutLocked(now)
	n.mu.Unlock()

	for {
		select {
		case <-n.stopCh:
			return
		case <-n.replicateCh:
			n.mu.Lock()
			isLeader := n.state == Leader
			n.mu.Unlock()
			if isLeader {
				n.replicateToAll()
			}
		case now := <-ticker.C:
			n.mu.Lock()
			isLeader := n.state == Leader
			var fire bool
			if !isLeader && now.After(n.electionDeadline) {
				fire = true
			}
			needReplicate := isLeader && now.Sub(n.lastReplicate) >= n.cfg.HeartbeatInterval
			if needReplicate {
				n.lastReplicate = now
			}
			n.mu.Unlock()
			if fire {
				n.startElection()
			}
			if needReplicate {
				n.replicateToAll()
			}
		}
	}
}

// startElection 任期自增并拉票；多数同意即成为 Leader（§4.3）。
func (n *Node) startElection() {
	n.mu.Lock()
	if n.state == Leader {
		n.mu.Unlock()
		return
	}
	n.state = Candidate
	n.currentTerm++
	n.votedFor = n.cfg.NodeID
	n.leaderID = ""
	term := n.currentTerm
	n.electionDeadline = n.electionTimeoutLocked(time.Now())
	if err := n.store.SaveMeta(storage.Meta{CurrentTerm: term, VotedFor: n.votedFor}); err != nil {
		n.log.Error("raft: persist meta before election", slog.String("err", err.Error()))
	}
	req := &VoteRequest{
		Term: term, CandidateID: n.cfg.NodeID,
		LastLogIndex: n.store.LastIndex(), LastLogTerm: n.store.LastTerm(),
	}
	type peerAddr struct{ id, addr string }
	peers := make([]peerAddr, 0, len(n.cfg.Peers))
	for p, addr := range n.cfg.Peers {
		if p != n.cfg.NodeID {
			peers = append(peers, peerAddr{id: p, addr: addr})
		}
	}
	majority := len(n.cfg.Peers)/2 + 1
	n.log.Info("raft: election started", slog.Uint64("term", term), slog.String("node", n.cfg.NodeID))
	n.mu.Unlock()

	votes := 1 // 自己（拉票前已持久化）
	var once sync.Once
	var wg sync.WaitGroup
	for _, peer := range peers {
		wg.Add(1)
		go func(p, addr string) {
			defer wg.Done()
			resp, err := n.tp.RequestVote(context.Background(), addr, req)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if resp.Term > n.currentTerm {
				n.stepDownLocked(resp.Term)
				return
			}
			if n.state != Candidate || n.currentTerm != term {
				return
			}
			if resp.VoteGranted {
				votes++
				if votes >= majority {
					once.Do(func() { n.becomeLeaderLocked() })
				}
			}
		}(peer.id, peer.addr)
	}
	wg.Wait()
}

func (n *Node) becomeLeaderLocked() {
	n.state = Leader
	n.leaderID = n.cfg.NodeID
	for p := range n.cfg.Peers {
		n.nextIndex[p] = n.store.LastIndex() + 1
		n.matchIndex[p] = 0
	}
	// Noop 占位：使先前 term 的已复制条目尽快可提交（经典 Raft 做法）
	noop := consensus.Command{Type: consensus.CmdNoop}
	entry := storage.Entry{Index: n.store.LastIndex() + 1, Term: n.currentTerm, Cmd: noop}
	if err := n.store.AppendEntries([]storage.Entry{entry}); err != nil {
		n.log.Error("raft: append noop", slog.String("err", err.Error()))
	}
	n.log.Info("raft: became leader", slog.Uint64("term", n.currentTerm), slog.String("node", n.cfg.NodeID))
	n.signalReplicateLocked()
	go n.fireLeaderChange(true)
}

func (n *Node) stepDownLocked(term uint64) {
	if term <= n.currentTerm {
		return
	}
	wasLeader := n.state == Leader
	n.currentTerm = term
	n.votedFor = ""
	n.state = Follower
	n.leaderID = ""
	if err := n.store.SaveMeta(storage.Meta{CurrentTerm: term}); err != nil {
		n.log.Error("raft: persist meta on stepdown", slog.String("err", err.Error()))
	}
	if wasLeader {
		n.log.Info("raft: stepped down", slog.Uint64("term", term), slog.String("node", n.cfg.NodeID))
		n.broadcastLocked()
		go n.fireLeaderChange(false)
	}
}

func (n *Node) fireLeaderChange(leader bool) {
	n.mu.Lock()
	cbs := make([]func(bool), len(n.leaderCbs))
	copy(cbs, n.leaderCbs)
	n.mu.Unlock()
	for _, cb := range cbs {
		func() {
			defer func() {
				if r := recover(); r != nil {
					n.log.Error("raft: leader change callback panicked", "panic", r)
				}
			}()
			cb(leader)
		}()
	}
}

// ---------- 复制 ----------

func (n *Node) replicateToAll() {
	for p := range n.cfg.Peers {
		if p != n.cfg.NodeID {
			go n.replicateToPeer(p)
		}
	}
}

func (n *Node) replicateToPeer(peer string) {
	// 冲突回退重试上限，防长分歧日志死循环
	for i := 0; i < 32; i++ {
		if !n.replicateOnce(peer) {
			return
		}
	}
}

// replicateOnce 向单个 peer 复制一轮；返回 true 表示需要立即重试（nextIndex 已调整）。
func (n *Node) replicateOnce(peerID string) bool {
	n.mu.Lock()
	if n.state != Leader {
		n.mu.Unlock()
		return false
	}
	peer, ok := n.cfg.Peers[peerID]
	if !ok || peer == "" {
		n.mu.Unlock()
		return false
	}
	term := n.currentTerm

	// 快照路径：peer 落后到快照点之前
	if n.nextIndex[peerID] <= n.snapIndex && n.snapIndex > 0 {
		req := &SnapshotRequest{Term: term, LeaderID: n.cfg.NodeID,
			LastIndex: n.snapIndex, LastTerm: n.snapTerm, Data: n.snapData}
		n.mu.Unlock()
		resp, err := n.tp.InstallSnapshot(context.Background(), peer, req)
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.state != Leader || n.currentTerm != term {
			return false
		}
		if err != nil {
			n.log.Warn("raft: install snapshot failed", slog.String("peer", peer), slog.String("err", err.Error()))
			return false
		}
		if resp.Term > term {
			n.stepDownLocked(resp.Term)
			return false
		}
		if resp.Success {
			n.nextIndex[peerID] = n.snapIndex + 1
			n.matchIndex[peerID] = n.snapIndex
			return true // 继续追日志
		}
		return false
	}

	next := n.nextIndex[peerID]
	prev := next - 1
	prevTerm, err := n.termAtLocked(prev)
	if err != nil {
		n.nextIndex[peerID] = n.snapIndex + 1 // prev 已被截断 → 走快照
		return true
	}
	hi := n.store.LastIndex() + 1
	if next+uint64(n.cfg.MaxEntriesPerRPC) < hi {
		hi = next + uint64(n.cfg.MaxEntriesPerRPC)
	}
	entries, err := n.store.Entries(next, hi)
	if errors.Is(err, storage.ErrCompacted) {
		n.nextIndex[peerID] = n.snapIndex + 1
		return true
	}
	if err != nil {
		n.log.Error("raft: read log", slog.String("err", err.Error()))
		n.mu.Unlock()
		return false
	}
	req := &AppendRequest{
		Term: term, LeaderID: n.cfg.NodeID,
		PrevLogIndex: prev, PrevLogTerm: prevTerm,
		Entries: entries, LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	resp, err := n.tp.AppendEntries(context.Background(), peer, req)

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.state != Leader || n.currentTerm != term {
		return false
	}
	if err != nil {
		return false // 网络失败：等下轮心跳
	}
	if resp.Term > term {
		n.stepDownLocked(resp.Term)
		return false
	}
	if resp.Success {
		if resp.MatchIndex > n.matchIndex[peerID] {
			n.matchIndex[peerID] = resp.MatchIndex
			n.nextIndex[peerID] = resp.MatchIndex + 1
		}
		n.maybeCommitLocked()
		return false
	}
	if resp.NeedsSnapshot {
		n.nextIndex[peerID] = n.snapIndex
		return true
	}
	// 冲突回退：优先采纳 follower 提示，否则逐格回退
	back := next - 1
	if resp.ConflictIndex > 0 && resp.ConflictIndex < next {
		back = resp.ConflictIndex
	}
	if back < 1 {
		back = 1
	}
	n.nextIndex[peerID] = back
	return true
}

// maybeCommitLocked 过半复制且属于当前 term → 推进 commitIndex（§4.4）。
func (n *Node) maybeCommitLocked() {
	majority := len(n.cfg.Peers)/2 + 1
	for N := n.store.LastIndex(); N > n.commitIndex; N-- {
		term, err := n.termAtLocked(N)
		if err != nil {
			return
		}
		if term != n.currentTerm {
			return // 经典约束：只直接提交当前 term 的条目（Noop 已保证及时解锁旧条目）
		}
		count := 1 // 自己
		for p := range n.cfg.Peers {
			if p != n.cfg.NodeID && n.matchIndex[p] >= N {
				count++
			}
		}
		if count >= majority {
			n.commitIndex = N
			n.broadcastLocked()
			return
		}
	}
}

// ---------- 应用与快照 ----------

func (n *Node) applyLoop() {
	defer close(n.appliedDone)
	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return
		}
		if n.lastApplied < n.commitIndex {
			gen := n.applyGen
			entries, err := n.store.Entries(n.lastApplied+1, n.commitIndex+1)
			n.mu.Unlock()
			if err != nil {
				n.log.Error("raft: read entries to apply", slog.String("err", err.Error()))
				time.Sleep(50 * time.Millisecond)
				continue
			}
			for _, e := range entries {
				if err := n.sm.Apply(e.Cmd); err != nil {
					// 编程错误（状态机对合法命令不允许失败，M1 策略）：fail-fast
					panic(fmt.Sprintf("raft: apply index %d (%s): %v", e.Index, e.Cmd.Type, err))
				}
				n.mu.Lock()
				if n.applyGen != gen { // 期间发生了快照恢复，本批次作废
					n.mu.Unlock()
					break
				}
				n.lastApplied = e.Index
				n.mu.Unlock()
			}
			n.mu.Lock()
			n.broadcastLocked() // Propose 等待 lastApplied，应用后也要广播
			n.mu.Unlock()
			n.maybeSnapshot()
			continue
		}
		ch := n.commitCh
		n.mu.Unlock()
		select {
		case <-ch:
		case <-n.stopCh:
			return
		}
	}
}

// maybeSnapshot 应用点位超过阈值 → 固化状态机快照并截断旧段（§4.6）。
func (n *Node) maybeSnapshot() {
	if n.snap == nil {
		return
	}
	n.mu.Lock()
	target := n.lastApplied
	if target-n.snapIndex < n.cfg.SnapThreshold {
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()

	data, err := n.snap.Snapshot()
	if err != nil {
		n.log.Error("raft: take snapshot", slog.String("err", err.Error()))
		return
	}
	n.mu.Lock()
	// 期间可能又推进：取两者较小值所在的点位不回退，直接固化当前 lastApplied
	target = n.lastApplied
	term, err := n.termAtLocked(target)
	if err != nil {
		n.log.Error("raft: snapshot term", slog.String("err", err.Error()))
		n.mu.Unlock()
		return
	}
	if err := n.store.SaveSnapshot(target, term, data); err != nil {
		n.log.Error("raft: save snapshot", slog.String("err", err.Error()))
		n.mu.Unlock()
		return
	}
	n.applyGen++
	n.snapIndex, n.snapTerm, n.snapData = target, term, data
	if err := n.store.CompactBefore(target); err != nil {
		n.log.Error("raft: compact", slog.String("err", err.Error()))
	}
	n.log.Info("raft: snapshot saved", slog.Uint64("index", target), slog.Uint64("term", term))
	n.mu.Unlock()
}

// ---------- RPC 处理器（HTTP 与内存测试共用） ----------

// HandleVote 处理 RequestVote；投票前先持久化 meta（Raft 正确性红线）。
func (n *Node) HandleVote(req *VoteRequest) (*VoteResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return &VoteResponse{Term: n.currentTerm}, nil // 已关闭节点不再投票/写盘
	}
	if req.Term < n.currentTerm {
		return &VoteResponse{Term: n.currentTerm}, nil
	}
	if req.Term > n.currentTerm {
		n.stepDownLocked(req.Term)
	}
	resp := &VoteResponse{Term: n.currentTerm}
	upToDate := req.LastLogTerm > n.store.LastTerm() ||
		(req.LastLogTerm == n.store.LastTerm() && req.LastLogIndex >= n.store.LastIndex())
	if (n.votedFor == "" || n.votedFor == req.CandidateID) && upToDate {
		if n.votedFor != req.CandidateID {
			n.votedFor = req.CandidateID
			if err := n.store.SaveMeta(storage.Meta{CurrentTerm: n.currentTerm, VotedFor: n.votedFor}); err != nil {
				n.log.Error("raft: persist vote", slog.String("err", err.Error()))
				return resp, nil
			}
		}
		resp.VoteGranted = true
		n.electionDeadline = n.electionTimeoutLocked(time.Now())
	}
	return resp, nil
}

// HandleAppend 处理 AppendEntries（含心跳）：一致性检查、冲突截断、提交推进。
func (n *Node) HandleAppend(req *AppendRequest) (*AppendResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := &AppendResponse{Term: n.currentTerm}
	if n.stopped {
		return resp, nil // 已关闭节点不再改写日志
	}
	if req.Term < n.currentTerm {
		return resp, nil
	}
	if req.Term > n.currentTerm {
		n.stepDownLocked(req.Term)
	}
	n.state = Follower
	n.leaderID = req.LeaderID
	n.electionDeadline = n.electionTimeoutLocked(time.Now())

	// prevLog 一致性
	if req.PrevLogIndex > n.store.LastIndex() {
		resp.ConflictIndex = n.store.LastIndex() + 1
		return resp, nil
	}
	prevTerm, err := n.termAtLocked(req.PrevLogIndex)
	if err != nil {
		resp.NeedsSnapshot = true
		return resp, nil
	}
	if prevTerm != req.PrevLogTerm {
		resp.ConflictIndex = req.PrevLogIndex
		return resp, nil
	}

	// 追加：跳过已匹配前缀，冲突处截断后整体重写
	last := req.PrevLogIndex
	i := 0
	for ; i < len(req.Entries); i++ {
		e := req.Entries[i]
		if e.Index <= n.store.LastIndex() {
			t, err := n.termAtLocked(e.Index)
			if err == nil && t == e.Term {
				last = e.Index
				continue
			}
			if err := n.store.TruncateAfter(e.Index - 1); err != nil {
				n.log.Error("raft: truncate on conflict", slog.String("err", err.Error()))
				return resp, nil
			}
		}
		break
	}
	if i < len(req.Entries) {
		if err := n.store.AppendEntries(req.Entries[i:]); err != nil {
			n.log.Error("raft: append entries", slog.String("err", err.Error()))
			return resp, nil
		}
		last = req.Entries[len(req.Entries)-1].Index
	}
	resp.Success = true
	resp.MatchIndex = last
	if req.LeaderCommit > n.commitIndex {
		c := min(req.LeaderCommit, n.store.LastIndex())
		if c > n.commitIndex {
			n.commitIndex = c
			n.broadcastLocked()
		}
	}
	return resp, nil
}

// HandleSnapshot 处理 InstallSnapshot：落盘 → 状态机跳变到快照点 → 追日志。
func (n *Node) HandleSnapshot(req *SnapshotRequest) (*SnapshotResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	resp := &SnapshotResponse{Term: n.currentTerm}
	if n.stopped {
		return resp, nil // 已关闭节点不再落快照
	}
	if req.Term < n.currentTerm {
		return resp, nil
	}
	if req.Term > n.currentTerm {
		n.stepDownLocked(req.Term)
	}
	n.state = Follower
	n.leaderID = req.LeaderID
	n.electionDeadline = n.electionTimeoutLocked(time.Now())

	if req.LastIndex < n.snapIndex {
		resp.Success = true // 已有更新快照
		return resp, nil
	}
	if err := n.store.SaveSnapshot(req.LastIndex, req.LastTerm, req.Data); err != nil {
		n.log.Error("raft: save installed snapshot", slog.String("err", err.Error()))
		return resp, nil
	}
	if n.snap != nil {
		if err := n.snap.Restore(req.Data); err != nil {
			n.log.Error("raft: restore installed snapshot", slog.String("err", err.Error()))
			return resp, nil
		}
	}
	n.applyGen++
	n.snapIndex, n.snapTerm, n.snapData = req.LastIndex, req.LastTerm, req.Data
	n.commitIndex = req.LastIndex
	n.lastApplied = req.LastIndex
	if err := n.store.CompactBefore(req.LastIndex); err != nil {
		n.log.Error("raft: compact after snapshot install", slog.String("err", err.Error()))
	}
	n.log.Info("raft: snapshot installed", slog.Uint64("index", req.LastIndex), slog.String("node", n.cfg.NodeID))
	resp.Success = true
	return resp, nil
}

// ---------- 内部工具 ----------

func (n *Node) termAtLocked(index uint64) (uint64, error) {
	switch {
	case index == 0:
		return 0, nil
	case index == n.snapIndex:
		return n.snapTerm, nil
	case index < n.snapIndex:
		return 0, storage.ErrCompacted
	case index == n.store.LastIndex():
		return n.store.LastTerm(), nil
	default:
		return n.store.Term(index)
	}
}

func (n *Node) electionTimeoutLocked(now time.Time) time.Time {
	window := uint64(n.cfg.ElectionMax - n.cfg.ElectionMin)
	return now.Add(n.cfg.ElectionMin + time.Duration(rand.Uint64N(window)))
}

func (n *Node) signalReplicateLocked() {
	select {
	case n.replicateCh <- struct{}{}:
	default:
	}
}

// broadcastLocked 唤醒所有等待提交/应用者（Propose、applier）。
func (n *Node) broadcastLocked() {
	close(n.commitCh)
	n.commitCh = make(chan struct{})
}
