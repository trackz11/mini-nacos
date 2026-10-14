# M3 实现规格：Raft 集群、快照持久化、权限认证与灰度发布

本文是 PRD 里程碑 M3 的实现级规格，标准与 design-m1/m2 一致：完整签名、协议与存储字节形态、幂等矩阵、并发规则、测试矩阵与任务拆解。读者：本项目实现者。前置：M1/M2 已合入（含 `Consensus`/`NotLeaderError`/`Router`/重放抑制钩子等 M3 预留缝）。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.1 | 2026-10-14 | zelin | 实现落地备注：① 转发中间件豁免 /raft/*（节点间 RPC 不得被当业务写代理）；② 认证中间件在用户表为空时放行 POST /v1/auth/user（bootstrap 首 admin 鸡生蛋）；③ LogStore 快照点即有效末位（InstallSnapshot 后 lastIndex 提升到快照点，否则追平死循环）与段内不连续滚新段；④ 认证场景验收由 server 测试覆盖（TestAuth_LoginRolesAndBootstrap），accept-m3.sh 聚焦集群与灰度 |
| v1.0 | 2026-10-14 | zelin | 初版：Raft 选主/复制/快照、lease 领导权接管、follower 写转发、LogStore 存储改造、JWT 三角色认证、配置灰度、测试与任务拆解 |

---

## 1. 范围

M3 交付五块：

1. **Raft 集群**：3 节点（容忍 1 故障，上限 5）、选举、日志复制、冲突回退、提交与应用；写仅 Leader 受理，Follower **服务端代理转发**（SDK/CLI 零改动）；naming lease 的领导权接管；
2. **持久化增强**：currentTerm/votedFor 元数据、WAL 分段与快照截断、InstallSnapshot、恢复 = 快照 + 增量重放；
3. **权限认证**：JWT（HS256）+ 三角色（admin/operator/reader，namespace 粒度），REST 与 WS 全覆盖，`--auth` 总开关，首个 admin 经一次性 bootstrap token 创建；
4. **灰度发布**：配置 beta（IP 白名单）→ 全量转正 / 放弃，按订阅连接来源 IP 推送对应版本；
5. **CLI**：`user`/`status`/`config beta` 命令族；SDK 仅新增 `WithToken`。

**不做**（PRD Non-goals 重申）：成员变更（成员表 = 启动配置固定）、learner、pipeline/批量心跳优化、配置加密、控制台、多数据中心。**简化与生产级 Raft 的差异**在 §4.10 逐条列明，不隐瞒。

## 2. 总体架构

```mermaid
flowchart TB
    subgraph clients["SDK / CLI（不感知谁是 Leader）"]
        W["写请求（任意节点）"]
        R["读请求 / WS 订阅（任意节点，最终一致）"]
    end
    subgraph cluster["Raft 集群（3 节点，成员固定）"]
        L["Leader n1<br/>受理写 + naming 巡检 + lastBeat<br/>Propose → 复制过半 → 提交 → 应用"]
        F2["Follower n2<br/>写请求代理转发 → Leader<br/>本地读/订阅推送"]
        F3["Follower n3（同 n2）"]
    end
    W -->|命中 Leader| L
    W -->|命中 Follower| F2
    F2 -- "HTTP 代理转发" --> L
    R --> F2
    L -- "AppendEntries / InstallSnapshot" --> F2
    L -- "AppendEntries" --> F3
    F2 -. "选举超时拉票" .-> L
```

关键决策表（本期定死，理由如下）：

| 决策 | 选择 | 理由 |
|---|---|---|
| 节点间 RPC | 同端口 HTTP/JSON（`/raft/*` 路径） | 3~5 节点规模性能无虞；日志可 `curl` 目睹，调试选举问题是刚需 |
| Follower 收到写请求 | **服务端代理转发**到 Leader | SDK/CLI 零改动、语义对单机模式透明；3 节点代理开销可忽略。二期量大再改 SDK 重定向 |
| 心跳/lastBeat 归属 | 只在 Leader（beat 经转发到达） | 与 M1「心跳不进 Raft」一致；代价是 Leader 切换需要接管宽限（§4.8） |
| 读语义 | 本地内存最终一致（不索 Leader） | 延续 M1/M2；强一致读不做（PRD 未要求） |
| 认证开关 | `--auth`，默认关 | 开发体验；开启后除 login/healthz/raft 全部要求 token |

## 3. 集群拓扑与配置

`internal/config` 扩展：`Cluster []string` 解除 M1 的「必须为空」限制，格式 `node1=127.0.0.1:18871,node2=127.0.0.1:18872,node3=127.0.0.1:18873`；`--node` 必须是成员之一。校验：成员数 1/3/5（1 = 单机模式仍走 standalone）；地址唯一；`--node` 在表内。新增 flag：`--auth`（bool）、`--auth-secret`（缺省自动生成并落 `{DataDir}/auth-secret`，0600）。

bootstrap 分支：`len(Cluster)==1` → 沿用 `standalone.New`（行为与 M2 完全一致）；否则 `raft.New`。

## 4. internal/raft：核心一致性

### 4.1 状态与参数

```go
// internal/raft/raft.go
type Config struct {
    NodeID            string
    Peers             map[string]string // nodeID → addr（含自己；addr 即服务端口，/raft/* 复用）
    ElectionMin       time.Duration     // 默认 1s
    ElectionMax       time.Duration     // 默认 1.5s（每次随机取区间值，防瓜分选票）
    HeartbeatInterval time.Duration     // 默认 500ms（即 AppendEntries 空载心跳）
    SnapThreshold     uint64            // 触发快照的已应用未快照日志条数，默认 10000
    MaxEntriesPerRPC  int               // 单次 AppendEntries 上限，默认 256
}
type Status struct { // /v1/operator/status 与 CLI status 的数据源
    NodeID, State                string // follower|candidate|leader
    Term, CommitIndex, LastIndex uint64
    LeaderID                     string
    LastAppliedSnapshot          uint64
}
func New(cfg Config, store storage.LogStore, sm consensus.StateMachine, logger *slog.Logger) (*Node, error)
func (n *Node) Propose(ctx context.Context, cmd consensus.Command) error // 实现 consensus.Consensus
func (n *Node) LeaderAddr() string
func (n *Node) Close() error
func (n *Node) OnLeaderChange(fn func(leader bool)) // bootstrap 挂巡检启停与 lease 接管
func (n *Node) Status() Status
```

单写者纪律延续：Propose 只在 Leader 受理，命令进本地日志后等「过半复制 + commitIndex 推进到含该 index」再返回（Apply 在 commit 推进线程同步执行）；Follower 上的 Propose 返回 `*NotLeaderError{Leader: leaderAddr}`（已知 Leader 时）或 ErrNoLeader（选举中）。

### 4.2 节点间 RPC（复用 HTTP 端口）

| 路径 | 方向 | 请求体要点 | 响应体要点 |
|---|---|---|---|
| `POST /raft/vote` | 候选人 → 全体 | term、candidateID、lastLogIndex、lastLogTerm | term、voteGranted（落盘投票前 fsync meta） |
| `POST /raft/append` | Leader → 各 Follower | term、leaderID、prevLogIndex、prevLogTerm、entries[]、leaderCommit | term、success、matchIndex（冲突时 conflictIndex 提示回退） |
| `POST /raft/snapshot` | Leader → 落后 Follower | term、leaderID、lastIncludedIndex/Term、快照字节 | term、success |

raft 包自带 `httpTransport`（每 peer 一个长连接复用的 `http.Client`，3s 超时）；这些路径**绕过** server 中间件直接挂在 mux 上（无鉴权——节点间信任由部署网络保障，PRD 已定）。

### 4.3 选举

```mermaid
sequenceDiagram
    participant F as Follower（选举超时 1~1.5s 随机）
    participant P as 其他节点
    Note over F: 未在超时窗口内收到 Leader 心跳
    F->>F: currentTerm++（先持久化 meta 再拉票）
    F->>P: RequestVote(term, lastLogIndex, lastLogTerm)
    P->>P: 拒绝比自己旧；比较日志新旧（lastLogTerm/Index）
    P-->>F: voteGranted（每 term 只投一票，投票前 fsync）
    alt 过半同意
        F->>F: 成为 Leader，nextIndex[所有]=lastIndex+1
        F->>P: 立即 AppendEntries（心跳）
        Note over F: OnLeaderChange(true)：启动巡检 + lease 接管宽限
    else 收到更高 term
        F->>F: 退回 Follower，更新 term
    end
```

正确性红线：**投票与任期变更前必须先持久化 meta**（currentTerm/votedFor）；日志完整性比较用 (lastLogTerm, lastLogIndex) 字典序。

### 4.4 复制与提交

- Leader 为每个 peer 维护 `nextIndex/matchIndex`；AppendEntries 失败（prevLog 不匹配）按 conflictIndex 回退 nextIndex 重试；
- commitIndex 推进规则：仅Leader、仅当前 term 内——`N > commitIndex 且 matchIndex[过半 peer] ≥ N 且 log[N].term == currentTerm` 时置 N；
- commit 推进后按序 `sm.Apply`（复用 M2 Router，天然多状态机分发），Apply 异常按 M1 策略 fail-fast panic；
- Follower 收到 `leaderCommit > commitIndex` 时取 `min(leaderCommit, lastIndex)` 推进并 Apply。

### 4.5 持久化（storage 改造为 LogStore）

```go
// internal/storage：WAL 演进为分段 LogStore，接口如下（单机 standalone 同样受益）
type Meta struct { CurrentTerm uint64; VotedFor string } // meta.json，每次变更 fsync
type Entry struct { Index, Term uint64; Cmd consensus.Command }
type LogStore interface {
    AppendEntries(es []Entry) error
    Entries(lo, hi uint64) ([]Entry, error) // [lo, hi)，越界返回可用部分
    Term(index uint64) (uint64, error)
    LastIndex() uint64
    TruncateAfter(index uint64) error // 冲突回退：删 index 之后的后缀
    CompactBefore(index uint64) error // 快照后删 index 之前的旧段
    SaveMeta(Meta) error
    LoadMeta() (Meta, error)
    SaveSnapshot(lastIndex, lastTerm uint64, data []byte) error // data/snapshot/NNN.snap（原子写：tmp+rename）
    LoadSnapshot() (lastIndex, lastTerm uint64, data []byte, ok bool, err error)
}
```

目录布局演进：`data/wal/00000001.log…`（每 1000 条一段，JSONL 行格式不变，可继续 `cat` 调试）+ `data/wal/meta.json` + `data/snapshot/NNNN.snap`。M1 的「尾部半行截断、中部损坏拒启」算法按段沿用。

### 4.6 快照与 InstallSnapshot

- 快照内容 = 三个状态机（naming/configsvc/authsvc）的全量聚合导出：`{"instances":[…], "configs":[…], "users":[…], "lastIndex":N, "lastTerm":T}`；
- 触发：`lastApplied - lastSnapshotIndex > SnapThreshold`（apply 线程顺手判断，Leader 与 Follower 各自本地做）；
- 快照后 `CompactBefore(lastSnapshotIndex)` 删旧段；重启恢复 = LoadSnapshot → 各状态机 Restore（replaying 抑制事件）→ 重放 (lastSnapshotIndex, LastIndex] 增量；
- 落后太多（nextIndex < 快照起点）的 Follower 收 InstallSnapshot：写盘 → 清空内存状态机 → Restore → 从快照点继续追日志。

### 4.7 Propose 语义与命令表增量

新增进入 Raft 的命令（Router 同步登记）：

| 命令 | 归属 | 说明 |
|---|---|---|
| `UpsertUser` / `DeleteUser` | authsvc | 用户与角色 |
| `PublishBeta` / `BetaRelease` / `BetaAbandon` | configsvc | 灰度三操作 |

### 4.8 naming lease 的领导权接管（本期最关键的正确性问题）

心跳经「follower 转发」全部落在 Leader，`lastBeat` 只存在于 Leader 内存。Leader 宕机后新 Leader 没有任何 lastBeat，若直接开巡检会把**全部实例**判超时摘除。解法——**接管宽限**：

```mermaid
sequenceDiagram
    participant SDK as SDK（心跳 5s）
    participant L1 as 旧 Leader n1
    participant L2 as 新 Leader n2
    SDK->>L1: PUT /v1/ns/beat（转发到达）
    Note over L1: 宕机
    SDK->>L2: beat（重试后经转发到达）
    Note over L2: 当选，OnLeaderChange(true)
    L2->>L2: StopLeaseCheck（先停巡检）<br/>TakeoverLeases()：为状态机中全部实例<br/>lease.Reset(now)（宽限一整个 EvictAfter）
    L2->>L2: 重启巡检
    SDK->>L2: 存活实例的后续心跳正常续约
    Note over L2: 死实例在宽限期后被正常摘除
```

naming 需要的两处改造（M1 签名演进）：

```go
func (s *Service) TakeoverLeases() // 为全部现存实例 lastBeat=now（宽限）
func (s *Service) SetLeaseCheckEnabled(on bool) // 巡检启停（替代 M1 的 Start-once 语义；单机模式恒开）
```

降级侧：旧 Leader 回到 Follower 时立即停巡检（不再产生翻转命令），它的内存 registry 继续由复制日志驱动保持一致。

### 4.9 读语义

延续「读本地内存、最终一致」。`/v1/operator/status` 暴露 term/commitIndex/lastIndex/leader，供运维判断收敛进度；CLI `status` 打印同构信息。

### 4.10 与生产级 Raft 的已知简化（诚实清单）

| 简化点 | 影响 | 接受理由 |
|---|---|---|
| commitIndex 不持久化，重启后靠「重放至 lastIndex + 选举约束」恢复 | 重启后可能重复 Apply 未确认条目 | 所有状态机幂等（M1 矩阵），重放安全 |
| 无预投票（pre-vote） | 网络分区节点反复拉票会推高 term | 3 节点 + 运维可控，教学取舍 |
| 无 leader lease 读、无 ReadIndex | 读到旧数据窗口存在 | 读最终一致的既定语义 |
| 心跳与日志同用 AppendEntries、无 pipeline | 复制吞吐有限 | 写频低（状态翻转 + 配置发布） |

自研受阻的兜底不变：`Consensus` 接口之下可整体替换 hashicorp/raft。

## 5. server：写转发中间件

链路变为 `recover → requestLog → auth（--auth 时）→ forward（写方法且本节点非 Leader 时）→ handler`。

| 规则 | 值 |
|---|---|
| 转发条件 | 请求方法 ∈ {POST, PUT, DELETE} 且路径属于写端点表 且 本节点非 Leader 且 集群模式 |
| 转发方式 | 服务端 `http.Client` 原样代理到 `LeaderAddr()`（Header/Body 透传），3s 超时 |
| 无 Leader（选举中） | 503 `{"code":503,"message":"no leader yet"}`（SDK 不处理，调用方重试） |
| 防回环 | 转发请求加内部头 `X-Mini-Nacos-Forwarded: <nodeID>`，Leader 收到带此头请求不再判断转发 |
| 写端点表 | `/v1/ns/instance`（POST/DELETE）、`/v1/ns/beat`（PUT）、`/v1/cs/config*`（POST/DELETE）、`/v1/auth/user*`（POST/DELETE） |
| 不转发 | 全部 GET、`/ws`（订阅推送本地即可，事件经 Raft 日志收敛） |

## 6. internal/authsvc：用户、JWT 与权限

### 6.1 模型与命令

```go
type User struct {
    Username   string   `json:"username"`
    PasswordHash string `json:"passwordHash"` // bcrypt（x/crypto，M3 引入）
    Role       string   `json:"role"`        // admin | operator | reader
    Namespaces []string `json:"namespaces"`  // operator/reader 的授权范围；admin 忽略
}
// 命令 payload：UpsertUserPayload{Operator, User}；DeleteUserPayload{Operator, Username}
```

第三个业务状态机（Router 登记 UpsertUser/DeleteUser），Apply 幂等：upsert 覆盖、delete 不存在 no-op；快照聚合含 users。密码校验不在 Apply（纯内存、无 IO——bcrypt 只发生在 Login 请求线程）。

### 6.2 JWT 与权限矩阵

- 签发：`POST /v1/auth/login {username,password}` → `{"token":…,"expiresAt":…}`；HS256，claims `{sub, role, nss, iat, exp}`，TTL 24h；secret 来自 `--auth-secret` 或 `{DataDir}/auth-secret`（首次自动生成 32 字节随机、0600）。无状态本地校验，代价：24h 内无法吊销（PRD 已接受）。
- 权限矩阵（authsvc.Authorize 纯函数）：

| 角色 | GET/订阅/WS | 注册/心跳/注销 | 配置发布/删除/灰度 | 用户管理 |
|---|---|---|---|---|
| admin | ✓ | ✓ | ✓ | ✓ |
| operator | 授权 ns 内 ✓ | 授权 ns 内 ✓ | 授权 ns 内 ✓ | ✗（403） |
| reader | 授权 ns 内 ✓ | ✗（403） | ✗（403） | ✗（403） |

- 覆盖面：REST 中间件解析 `Authorization: Bearer`；WS 连接经 query 参数 `?token=…`（升级前校验，失败 401）；`/healthz`、`/v1/auth/login`、`/raft/*` 豁免。

### 6.3 首个 admin（bootstrap token）

```mermaid
sequenceDiagram
    participant OP as 运维
    participant S as 集群（--auth on，用户表为空）
    S->>S: 启动检测：authsvc 无任何用户
    S-->>OP: 日志打印一次性 bootstrap token（10 分钟有效，存内存）
    OP->>S: POST /v1/auth/user {admin…} + 头 X-Bootstrap-Token
    S->>S: 校验并消费 token → UpsertUser(admin) 经 Raft
    Note over S: 之后一切走正常 JWT
```

## 7. 灰度发布（configsvc 扩展）

`Config` 增加字段 `Gray *GrayConfig`（nil = 无灰度）：

```go
type GrayConfig struct {
    Content   string   `json:"content"`
    Digest    string   `json:"digest"`
    Whitelist []string `json:"whitelist"` // 客户端来源 IP 列表
}
```

命令幂等矩阵：

| 命令 | 前置 | 效果与推送 |
|---|---|---|
| `PublishBeta{Key, Content, Whitelist}` | 配置存在（不存在 → 错误，不落日志） | 覆盖 Gray；**仅向白名单内订阅连接**推 beta 内容 |
| `BetaRelease{Key}` | 存在 Gray | 正式版 ← beta，Gray 清空；向**全部**订阅者推新正式版 |
| `BetaAbandon{Key}` | 存在 Gray | Gray 清空；向**白名单内**订阅者推回正式版（其余从未变过） |

版本判定归 WS 网关：conn 在升级时记录 `remoteIP`（`r.RemoteAddr` 去端口）；`onConfigEvent` 对带 Gray 的配置按 `remoteIP ∈ Whitelist` 选择 beta/正式内容推送；订阅时的差异比对同理。REST `GET /v1/cs/config` 返回正式版 + gray 元信息（beta 内容不对非白名单 REST 调用者隐藏——灰度只作用于推送通道，运维可见全貌，与 Nacos beta 语义一致）。

## 8. HTTP API 增量

| 路由 | 方法 | 鉴权 | 说明 |
|---|---|---|---|
| `/v1/auth/login` | POST | 豁免 | 换 JWT |
| `/v1/auth/user` | POST | admin | 创建/更新用户（UpsertUser 命令） |
| `/v1/auth/user` | DELETE | admin | 删除用户 |
| `/v1/auth/user/list` | GET | admin | 用户列表（不含 hash） |
| `/v1/cs/config/beta` | POST | operator | 发布/更新 beta（body：dataId/group/namespace/content/ips） |
| `/v1/cs/config/beta/release` | POST | operator | beta 转正 |
| `/v1/cs/config/beta/abandon` | POST | operator | 放弃 beta |
| `/v1/operator/status` | GET | 登录用户 | 节点角色/term/commitIndex/leader |

## 9. CLI 增量

| 命令 | 说明 |
|---|---|
| `user init` | 用日志里的 bootstrap token 创建首个 admin（提示输入用户名/密码） |
| `user create / passwd / grant / list` | 用户管理（需 admin token：`--token` flag 或 `MININACOS_TOKEN`） |
| `status` | 连 `--server`，打印 state/term/commitIndex/leader |
| `config beta / beta-release / beta-abandon` | 灰度三操作（`--ips` 逗号分隔白名单） |

## 10. SDK 增量（仅一项）

`WithToken(token string)`：REST 请求带 `Authorization: Bearer`；WS URL 追加 `?token=`。其余（重连/重放/心跳重注册/转发无感知）零改动。

## 11. 确定性守则（沿用 + 新增）

沿用 design-m1 §10 / design-m2 §10 全部。新增：快照导出与 Restore 不读时钟（时间戳原样搬运）；`TakeoverLeases` 是运行态副作用、不落日志；leader-only 巡检保证同一时刻全集群只有一个节点产生翻转命令。

## 12. 测试矩阵

| 层 | 用例 | 断言要点 |
|---|---|---|
| raft（内存 transport，3 节点） | `TestRaft_ElectLeader` / `TestRaft_SingleLeaderPerTerm` | 唯一 Leader；当选后心跳抑制他人 |
| raft | `TestRaft_ReplicateAndApply` | Propose 过半提交后**所有**节点 Apply 一致 |
| raft | `TestRaft_FollowerProposeRedirect` | Follower Propose 返回 NotLeaderError 且 Leader 地址正确 |
| raft | `TestRaft_LogConflictBacktrack` | 预置分歧日志，回退追平 |
| raft | `TestRaft_MetaPersistBeforeVote` | 崩溃重启后同 term 不二票 |
| raft | `TestRaft_KillLeaderReelect` | kill Leader → 3s 内新 Leader、写恢复、旧 Leader 回归追平 |
| raft | `TestRaft_SnapshotAndRestore` | 超阈值触发快照 + 旧段删除 + 重启恢复等价 |
| raft | `TestRaft_InstallSnapshot` | 落后节点经快照追平 |
| naming | `TestTakeover_LeaseGrace` | Leader 切换后存活实例不被误摘、死实例在宽限后被摘 |
| server | `TestForward_WriteProxy` | Follower 写请求被代理到 Leader；选举中 503；带转发头不回环 |
| authsvc | `TestAuth_LoginRoles` | 正确 token 24h；错密码 401；reader 写 403；operator 跨 ns 403 |
| authsvc | `TestAuth_BootstrapToken` | 一次性、10 分钟过期 |
| ws | `TestGray_PushByWhitelist` | 白名单内连接收 beta、名单外收正式版；release 后全员新正式版 |
| 集成 | `TestM3_ThreeNodeFullStack` | 3 进程（独立 DataDir/端口）：注册→kill leader→写恢复→配置发布推送→灰度→重启旧 Leader 数据追平 |

## 13. 验收脚本

`scripts/accept-m3.sh`（本机 3 进程：18871/18872/18873，独立 DataDir；依赖 curl + jq-free 断言）：

1. 三节点启动 → `/v1/operator/status` 出现唯一 Leader；
2. 向 **Follower** 发注册请求（验证转发）→ 任一节点可查到；
3. kill Leader → 5s 内新 Leader 产生、写请求恢复成功、实例数据一致；
4. 重启旧 Leader → 追平（status 的 lastIndex 收敛）；
5. `--auth on` 场景独立段：无 token 401 → login → reader 发布 403 → admin 发布 200；
6. 灰度段：发布 beta（白名单=本机 IP）→ subscriber 收到 beta 内容 → release 后收到正式版。
Makefile 增 `accept-m3`。Docker Compose 三节点编排列 P2。

## 14. 任务拆解（依赖序）

| # | 任务 | 产出 | 验收口径 |
|---|---|---|---|
| 1 | storage → LogStore | 分段/meta/截断/快照接口 + WAL 迁移实现 | 单测：分段读写、TruncateAfter/CompactBefore、meta fsync、快照原子写 |
| 2 | raft 骨架 + 选举 | 状态机、随机超时、/raft/vote、内存 transport | §12 选举两用例 |
| 3 | raft 复制与提交 | AppendEntries、回退、commit 推进、Apply→Router、Propose | §12 复制三用例 |
| 4 | raft 持久化与恢复 | meta 落盘、重启恢复（日志/快照） | §12 meta/恢复用例 |
| 5 | 快照 + InstallSnapshot | 状态机聚合导出/Restore、触发阈值、InstallSnapshot | §12 快照两用例 |
| 6 | naming 领导权改造 | SetLeaseCheckEnabled/TakeoverLeases + OnLeaderChange 接线（bootstrap 单机/集群两分支） | §12 Takeover 用例 |
| 7 | server 转发中间件 | 写端点代理、503、防回环 | §12 Forward 用例 |
| 8 | authsvc + JWT | 用户状态机、login、auth 中间件（REST+WS）、bootstrap token | §12 auth 三用例 |
| 9 | 灰度 | Gray 模型/三命令/白名单推送（ws remoteIP） | §12 Gray 用例 |
| 10 | API/CLI 增量 | §8/§9 全部端点与命令 | 手工冒烟 + 集成测试内覆盖 |
| 11 | 集成 + 验收 | TestM3_ThreeNodeFullStack、accept-m3.sh、Makefile、README | `make test` 全绿 + `make accept-m3` 绿 |
| 12 | 收尾 | design-m3 实现备注、PRD changelog | 文档与代码一致 |

## 15. 风险

| 风险 | 判断与对策 |
|---|---|
| 自研 Raft 边角正确性（脑裂、日志回退死循环、快照点竞争） | 内存 transport 全量用例 + kill-leader 集成测试是验收门槛；接口之下保留 hashicorp/raft 兜底 |
| 转发请求风暴（心跳全走 Leader 代理） | 3 节点玩具级可忽略；已留二期「SDK 重定向」升级路径 |
| lease 依赖 Leader 本地时钟 | 时钟回拨会造成误摘/晚摘，接受（单 Leader 处理全部 beat，无跨节点时钟比较） |
| commitIndex 不持久化的重复 Apply | 状态机全幂等（M1 矩阵），重放安全，§4.10 已列明 |
| bcrypt/JWT 引入依赖 | x/crypto + 标准库 hmac/sha256，无传递依赖负担 |
