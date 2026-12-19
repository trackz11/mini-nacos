// Package raft 实现教学级 Raft（design-m3 §4）：3~5 节点、选举、日志复制、
// 冲突回退、快照与 InstallSnapshot。节点间 RPC 走 HTTP/JSON（复用服务端口 /raft/*），
// 日志可 curl 目睹，便于调试选举问题。
package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/trackz11/mini-nacos/internal/storage"
)

// ---------- RPC 类型（design-m3 §4.2） ----------

// VoteRequest RequestVote：term/候选人 + 其日志末位（日志新旧比较用）。
type VoteRequest struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidateId"`
	LastLogIndex uint64 `json:"lastLogIndex"`
	LastLogTerm  uint64 `json:"lastLogTerm"`
}

type VoteResponse struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"voteGranted"`
}

// AppendRequest 复制与心跳共用；Entries 为空即心跳。
type AppendRequest struct {
	Term         uint64          `json:"term"`
	LeaderID     string          `json:"leaderId"`
	PrevLogIndex uint64          `json:"prevLogIndex"`
	PrevLogTerm  uint64          `json:"prevLogTerm"`
	Entries      []storage.Entry `json:"entries"`
	LeaderCommit uint64          `json:"leaderCommit"`
}

type AppendResponse struct {
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	MatchIndex    uint64 `json:"matchIndex"`
	ConflictIndex uint64 `json:"conflictIndex"` // >0 时 Leader 应回退 nextIndex
	NeedsSnapshot bool   `json:"needsSnapshot"` // 请求区间已被快照截断
}

type SnapshotRequest struct {
	Term      uint64 `json:"term"`
	LeaderID  string `json:"leaderId"`
	LastIndex uint64 `json:"lastIndex"`
	LastTerm  uint64 `json:"lastTerm"`
	Data      []byte `json:"data"`
}

type SnapshotResponse struct {
	Term    uint64 `json:"term"`
	Success bool   `json:"success"`
}

// Transport 节点间通信抽象；生产用 HTTP，测试用内存直连。
type Transport interface {
	RequestVote(ctx context.Context, to string, req *VoteRequest) (*VoteResponse, error)
	AppendEntries(ctx context.Context, to string, req *AppendRequest) (*AppendResponse, error)
	InstallSnapshot(ctx context.Context, to string, req *SnapshotRequest) (*SnapshotResponse, error)
}

// ---------- HTTP 传输（生产） ----------

const rpcTimeout = 3 * time.Second

type httpTransport struct {
	client *http.Client
}

// NewHTTPTransport 节点间通信客户端；连接复用。
func NewHTTPTransport() Transport {
	return &httpTransport{client: &http.Client{Timeout: rpcTimeout}}
}

func (t *httpTransport) post(ctx context.Context, to, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	c, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(c, http.MethodPost, "http://"+to+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpResp, err := t.client.Do(httpReq)
	if err != nil {
		return err
	}
	defer httpResp.Body.Close()
	if httpResp.StatusCode != http.StatusOK {
		return fmt.Errorf("raft rpc %s to %s: http %d", path, to, httpResp.StatusCode)
	}
	return json.NewDecoder(httpResp.Body).Decode(resp)
}

func (t *httpTransport) RequestVote(ctx context.Context, to string, req *VoteRequest) (*VoteResponse, error) {
	var out VoteResponse
	if err := t.post(ctx, to, "/raft/vote", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (t *httpTransport) AppendEntries(ctx context.Context, to string, req *AppendRequest) (*AppendResponse, error) {
	var out AppendResponse
	if err := t.post(ctx, to, "/raft/append", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (t *httpTransport) InstallSnapshot(ctx context.Context, to string, req *SnapshotRequest) (*SnapshotResponse, error) {
	var out SnapshotResponse
	if err := t.post(ctx, to, "/raft/snapshot", req, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// HTTPHandler 把节点的三个 RPC 处理器挂成 http.Handler；
// bootstrap 将其挂在 /raft/ 下并绕过业务中间件（节点间信任由部署网络保障）。
func HTTPHandler(n *Node) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft/vote", rpcHandler(n.HandleVote))
	mux.HandleFunc("POST /raft/append", rpcHandler(n.HandleAppend))
	mux.HandleFunc("POST /raft/snapshot", rpcHandler(n.HandleSnapshot))
	return mux
}

func rpcHandler[Req any, Resp any](h func(*Req) (*Resp, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req Req
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp, err := h(&req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}
}
