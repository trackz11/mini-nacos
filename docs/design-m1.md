# M0+M1 实现规格：工程骨架与服务注册发现

本文是 PRD 里程碑 M0+M1 的实现级规格：依赖选型、包结构与分层、每个包的完整类型与函数签名、WAL 字节级语义、并发与确定性规则、测试用例清单与任务拆解。读者：本项目实现者（人或编码代理）——本文自包含，按 §13 任务表逐项实现，每项有独立验收口径。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v2.1 | 2026-10-14 | zelin | 实现落地备注：naming.Service 增加 BindConsensus（装配顺序需要，见 §7.5）；服务条目随最后一个实例移除而删除 |
| v2.0 | 2026-10-14 | zelin | 升级为实现规格：补全类型/函数签名、WAL 损坏恢复算法、Apply 幂等矩阵、锁序与确定性守则、Beat 复活路径（MarkHealthy）、测试矩阵与任务拆解；服务端 TTL 配置更名 LeaseTTL/EvictAfter/CheckEvery（Interval 属 SDK 概念，移出服务端） |
| v1.0 | 2026-10-14 | zelin | 初版：依赖选型、目录分层、Consensus/WAL/naming 设计、M1 任务拆解 |

---

## 1. 范围

交付**单机模式**注册中心：5 个 REST 端点 + `/healthz`；写操作经 Command → 一致性层（单机直通）→ WAL 落盘 → 状态机应用；心跳纯内存续约；重启经 WAL 重放恢复；WS/gRPC/Raft/SDK 只留接口与目录占位。验收 = PRD §8 的 M0/M1 场景，落在本文 §11 测试矩阵与 §12 验收脚本。

## 2. 技术选型与依赖

原则：能用标准库不引第三方；M1 运行时第三方依赖仅 1 个。

| 关注点 | 选择 | 理由 | 放弃的替代 |
|---|---|---|---|
| Go 版本 | ≥ 1.22 | `net/http` 原生方法路由（`mux.HandleFunc("POST /v1/ns/instance", …)`） | chi、gin、echo |
| HTTP | 标准库 | 同上；中间件函数嵌套即可 | gin / echo |
| CLI | spf13/cobra | 子命令族多、help 自动生成 | urfave/cli、纯 flag |
| 日志 | `log/slog` | 结构化 JSON、零依赖 | zap、zerolog |
| 配置 | flags + env 自写 | 项少，viper 传递依赖多 | viper |
| WAL | 自研 JSONL | 教学目标 + `cat` 可调试；心跳不进 WAL，写频低 | bbolt |
| 测试断言 | stretchr/testify（dev） | 表驱动配套 | 标准库自写 |
| WebSocket | gorilla/websocket（M2 引入） | 选型已定，本期不装 | coder/websocket |
| bcrypt | x/crypto/bcrypt（M3 引入） | 标准选择 | — |

```bash
git init && go mod init github.com/trackz11/mini-nacos   # module 路径按实际仓库调整
go get github.com/spf13/cobra@latest
go get github.com/stretchr/testify@latest
```

## 3. 工程骨架与分层

```text
mini-nacos/
├── cmd/mini-nacos/main.go        # 入口：仅 cmd.Execute()
├── internal/
│   ├── cmd/                      # cobra：root.go / server.go / version.go
│   ├── bootstrap/                # 装配根：依赖组装、启动恢复、优雅退出
│   ├── config/                   # 配置结构 + flags/env 加载与校验
│   ├── server/                   # 路由、中间件、handler、DTO
│   ├── naming/                   # 类型、registry、lease、notifier、Service 门面
│   ├── consensus/                # Command/Consensus/StateMachine 接口（纯接口）
│   │   └── standalone/           # 单机直通实现（M3 增 raft/）
│   ├── storage/                  # WAL（JSONL）
│   ├── ws/ configsvc/ auth/      # M2/M3 填充，建目录放 doc.go 占位
├── sdk/                          # Go SDK（M2 填充，doc.go 占位）
├── docs/ scripts/accept-m1.sh Makefile .gitignore .golangci.yml
```

```mermaid
flowchart TB
    subgraph bin["单二进制 mini-nacos"]
        CLI["internal/cmd<br/>cobra 子命令"] --> BOOT["internal/bootstrap<br/>组装与生命周期"]
        BOOT --> SRV["internal/server<br/>路由 + 中间件 + handler"]
        SRV --> NM["internal/naming<br/>registry / lease / 事件"]
        NM --> CON["internal/consensus<br/>接口层（纯接口）"]
        CON --> SA["consensus/standalone<br/>单机直通实现"]
        SA --> ST["internal/storage<br/>WAL"]
    end
    SDK["sdk/<br/>只走公网 HTTP，永不 import internal"]
    SDK -.-> SRV
```

import 规则（CI/lint 保证）：箭头方向单向；`server` 不 import `consensus` 子包实现；`naming` 只依赖 `consensus` 接口；`sdk` 不 import `internal/**`。

## 4. 配置：internal/config

```go
type Config struct {
    Port      int            // 默认 8848
    DataDir   string         // 默认 ./data
    NodeID    string         // 默认 "solo"
    Cluster   []string       // M1 必须为空，非空启动报错 "cluster mode lands in M3"
    WALSync   string         // "always" | "interval"
    WALSyncMs int            // interval 模式刷盘周期 ms，默认 200
    LogLevel  string         // debug|info|warn|error，默认 info
    Heartbeat HeartbeatConfig
}
type HeartbeatConfig struct {
    LeaseTTL   time.Duration // 距最后一次心跳多久判不健康，默认 15s
    EvictAfter time.Duration // 距最后一次心跳多久摘除，默认 30s
    CheckEvery time.Duration // lease 巡检周期，默认 1s
}
func Load(fs *pflag.FlagSet) (*Config, error)  // 默认值 → env 覆盖 → flag 覆盖 → 校验
```

加载与校验规则：env 前缀 `MININACOS_`，duration 用 `time.ParseDuration`；校验项——Port 1~65535、DataDir 非空、WALSync ∈ {always, interval}、LeaseTTL > 0、EvictAfter ≥ LeaseTTL、CheckEvery > 0、Cluster 为空；任一不满足返回带字段名的错误。flag 与 env 对应表：

| flag | env | 默认 |
|---|---|---|
| `--port` | `MININACOS_PORT` | 8848 |
| `--data-dir` | `MININACOS_DATA_DIR` | ./data |
| `--node` | `MININACOS_NODE_ID` | solo |
| `--cluster`（逗号分隔） | `MININACOS_CLUSTER` | 空 |
| `--wal-sync` / `--wal-sync-ms` | `MININACOS_WAL_SYNC` / `MININACOS_WAL_SYNC_MS` | always / 200 |
| `--lease-ttl` / `--evict-after` / `--check-every` | 同名大写 | 15s / 30s / 1s |
| `--log-level` | `MININACOS_LOG_LEVEL` | info |

## 5. 一致性层：internal/consensus + standalone

所有写操作收敛为 Command；HTTP handler 不直接改内存。M3 只替换 `standalone` 实现，接口不变。

```go
package consensus

type CommandType string
const (
    CmdRegister      CommandType = "Register"
    CmdDeregister    CommandType = "Deregister"
    CmdMarkUnhealthy CommandType = "MarkUnhealthy"
    CmdMarkHealthy   CommandType = "MarkHealthy"
    CmdEvict          CommandType = "Evict"
)
type Command struct {
    Type    CommandType     `json:"type"`
    Payload json.RawMessage `json:"payload"` // 各命令操作体的 JSON；RawMessage 保证嵌套可读
}
func NewCommand(t CommandType, v any) (Command, error)   // payload 序列化集中于此
func DecodePayload(c Command, v any) error               // 反序列化集中于此

type StateMachine interface{ Apply(cmd Command) error }  // 必须幂等，见 §7.2
type Consensus interface {
    Propose(ctx context.Context, cmd Command) error // 提交并等待应用完成
    LeaderAddr() string                             // 单机恒返回 NodeID
    Close() error
}
type NotLeaderError struct{ Leader string } // M1 不会产生；为 M3 重定向预留
func (e *NotLeaderError) Error() string
```

单机实现语义（`standalone.New(wal, sm)`）：

- **构造即恢复**：`New` 内部先 `wal.Replay` 逐条 `sm.Apply`（replay 模式，见 §7.4 事件抑制），完成后进入服务态；
- `Propose`：`wal.Append`（按 fsync 策略刷盘）→ `sm.Apply` → 返回。全程持锁串行，天然满足「单写者」；
- **Apply 错误策略**：参数校验在 handler 完成，Apply 对合法命令不允许失败；遇到未知命令类型或 payload 解码失败视为编程错误，panic 并携带命令内容（fail-fast，开发期暴露）；因此 `Propose` 的错误仅可能来自 WAL。
- 注册一次请求的全路径：

```mermaid
sequenceDiagram
    participant C as SDK / curl
    participant H as HTTP handler
    participant N as naming.Service
    participant CO as standalone
    participant W as WAL 文件
    participant R as registry 内存

    C->>H: POST /v1/ns/instance
    H->>H: 参数校验
    H->>N: Register(input)
    N->>CO: Propose(Register)
    CO->>W: 追加一行 JSONL + fsync
    CO->>R: StateMachine.Apply
    R-->>N: lease 副作用 + 广播 ChangeEvent
    N-->>H: ok
    H-->>C: 200 {"ok":true}
```

## 6. 存储：internal/storage（WAL）

文件：`{DataDir}/wal/wal.log`，JSONL，一行一条；单文件不滚动（分段与截断 M3 随快照引入，接口已兼容）。

```go
type WAL struct{ /* mu sync.Mutex; f *os.File; lastIndex uint64; syncMode … */ }
func OpenWAL(dir string, syncMode string, syncInterval time.Duration) (*WAL, error)
func (w *WAL) Append(cmd consensus.Command) (index uint64, err error) // index=lastIndex+1
func (w *WAL) Replay(apply func(index uint64, cmd consensus.Command) error) error
func (w *WAL) LastIndex() uint64
func (w *WAL) Close() error // 关闭前确保刷盘
```

行格式（index/term 为日志层字段，term 单机恒 1，为 M3 预留）：

```json
{"index":42,"term":1,"cmd":{"type":"Register","payload":{"instance":{"serviceName":"order-svc","ip":"10.1.2.3","port":8080}}}}
```

- **Append**：JSON 编码整行 + `\n` → 写入 → `always` 模式每条 `f.Sync()`；`interval` 模式由后台 ticker 每 `WALSyncMs` 刷一次（Close 时强制刷）。互斥锁串行化。
- **Replay 损坏恢复算法**（崩溃时半写是唯一预期损坏）：
  1. 用 `bufio.Reader.ReadBytes('\n')` 逐行读，记 `goodOffset`（已成功解码的累计字节数）；
  2. 每行做 JSON 解码并校验 `index == lastIndex+1` 连续；成功则 `apply` 并推进 `goodOffset`/`lastIndex`；
  3. **尾部损坏**（EOF 前无 `\n` 的半行，或最后一行解码失败）→ `f.Truncate(goodOffset)` 丢弃，属正常恢复；
  4. **中部损坏**（第 N 行损坏且其后还有完整行）→ 返回错误拒绝启动（数据完整性事故，宁可人工介入不可静默丢日志）；
  5. 空文件/目录不存在 → 直接创建，`lastIndex=0`。

重启恢复全流程与僵尸实例语义（PRD 已确认）：

```mermaid
flowchart LR
    A["启动"] --> B["OpenWAL + Replay<br/>尾部半行截断"]
    B --> C["逐条 Apply 到空注册表<br/>（replay 模式：不发事件）"]
    C --> D["lease 重建：lastBeat=now<br/>不继承历史心跳时间"]
    D --> E["启动巡检 + HTTP"]
    E --> F["≤EvictAfter 内僵尸被巡检摘除<br/>存活 SDK 同时自动重注册"]
```

## 7. 命名服务：internal/naming

### 7.1 类型与命令 payload

```go
type InstanceKey struct {
    Namespace, ServiceName, IP string
    Port                        int
}
func (k InstanceKey) String() string // "ns#svc#ip#port"，registry/lease/WAL 三处共用同一 key 空间

type Instance struct {
    Namespace, ServiceName     string
    IP                         string
    Port                       int
    Weight                     float64
    Metadata                   map[string]string
    Healthy                    bool
    RegisteredAt               time.Time // 取自 payload 而非 Apply 时刻，保证重放/复制确定性
}

type RegisterPayload   struct{ Instance Instance }        // Apply 强制 Healthy=true
type DeregisterPayload struct{ Key InstanceKey }
type HealthPayload     struct{ Key InstanceKey; Healthy bool; Reason string } // reason: "ttl" | "beat"
type EvictPayload      struct{ Key InstanceKey; Reason string }               // reason: "ttl"
```

### 7.2 registry 与 Apply 幂等矩阵

`registry`：`services map[string]*Service`（key=`ns#svc`）、`instances map[string]*Instance`（key=InstanceKey.String()），`sync.RWMutex` 保护；`replaying atomic.Bool`。`Apply(cmd)` 按下表执行，**每个格子都必须幂等**——这是 M3 集群下各节点状态机演化一致的基础，也是旧 Leader 复活后重复翻转命令的安全网：

| 命令 \ 当前态 | 实例不存在 | 健康 | 不健康 | lease 副作用 | 事件 |
|---|---|---|---|---|---|
| Register | 插入，Healthy=true | 覆盖，Healthy=true | 覆盖，Healthy=true | Reset | 发 |
| Deregister | no-op | 删除 | 删除 | Remove | 发（仅删除时） |
| MarkUnhealthy | no-op | 置 false | no-op | — | 发（仅翻转时） |
| MarkHealthy | no-op | no-op | 置 true | — | 发（仅翻转时） |
| Evict | no-op | 删除 | 删除 | Remove | 发（仅删除时） |

### 7.3 lease 管理与巡检

```go
type leaseManager struct { /* mu sync.Mutex; lastBeat map[string]time.Time; cfg; reg *registry; cons Consensus */ }
func (m *leaseManager) Renew(key InstanceKey) error // 无 key → ErrInstanceNotFound；否则 lastBeat=now
func (m *leaseManager) Reset(key)                   // Apply(Register) 副作用：lastBeat=now
func (m *leaseManager) Remove(key)                  // Apply(Deregister/Evict) 副作用
func (m *leaseManager) Start(ctx context.Context)   // ticker=CheckEvery → checkOnce
```

```mermaid
flowchart TB
    T["checkOnce：每 CheckEvery 执行"] --> SCAN["全量扫描 lastBeat<br/>1 万实例 O(n) 微秒级"]
    SCAN --> D1{"now > lastBeat+LeaseTTL<br/>且实例健康"}
    D1 -->|是| P1["Propose MarkUnhealthy(reason=ttl)"]
    D1 -->|否| D2{"now > lastBeat+EvictAfter"}
    D2 -->|是| P2["Propose Evict(reason=ttl)"]
    D2 -->|否| SKIP["跳过"]
    P1 --> A["Apply 幂等落地 → 广播事件"]
    P2 --> A
```

要点：巡检**不改内存**，只产生命令（与 HTTP 写同一条 Propose 通道，串行化）；`lastBeat` 是运行态，不进 WAL、重启不恢复；MarkHealthy 由 Beat 路径触发（见 7.5）。

### 7.4 事件通知

```go
type ChangeEvent struct { Namespace, ServiceName string; Instances []*Instance /*全量拷贝，按 Key 排序*/ }
func (n *Notifier) Subscribe(fn func(ChangeEvent)) // M1 订阅者：slog、测试；M2：WS 网关
```

发布规则：仅在状态真实变化时发（矩阵表「发」的格子）；`replaying=true` 期间一律不发；每个订阅者独立 goroutine + panic recover，慢订阅者不阻塞 Apply（发布在锁外，快照已拷贝）。

### 7.5 Service 门面与 Beat 复活路径

```go
func New(cfg config.HeartbeatConfig, cons consensus.Consensus, logger *slog.Logger) *Service // 实现 StateMachine
func (s *Service) Register(ctx, in RegisterInput) error     // RegisteredAt=now → NewCommand → Propose
func (s *Service) Deregister(ctx, key InstanceKey) error
func (s *Service) Beat(key InstanceKey) error               // 见下
func (s *Service) ListInstances(ns, svc string, healthyOnly bool) ListResult
func (s *Service) ListServices(ns string, offset, limit int) ([]string, int)
func (s *Service) Subscribe(fn func(ChangeEvent))
func (s *Service) Close() // 停巡检
func (s *Service) Start(ctx context.Context) // 启动巡检（与 New 分开；bootstrap 先装配恢复再启动）
```

实现备注（v2.1）：装配顺序上 standalone 构造需要先有状态机，因此 `New` 允许 cons 为 nil，随后经 `BindConsensus(cons)` 绑定（仅一次，绑定前调用写路径返回错误；重放路径只产生读副作用，不受影响）。

`Beat` 的完整语义：`lease.Renew`（无 key → ErrInstanceNotFound → HTTP 404，**M2 SDK 收 404 即重注册**）；续约后若实例当前不健康 → `Propose MarkUnhealthy→Healthy=true, reason=beat`（即 MarkHealthy）。竞态无害：若此刻实例已被 Evict，MarkHealthy 落到「实例不存在」格子，no-op。

### 7.6 锁与并发规则

| 规则 | 内容 |
|---|---|
| 锁清单 | registry.mu（RW）、lease.mu、notifier.mu、wal.mu；`registry.mu` 与 `lease.mu` **禁止同时持有**（Apply 路径：先改 registry 释放，再做 lease 副作用） |
| 单写者 | 一切内存变更只能发生在 `Apply` 内；`Apply` 只被 `Propose`（串行锁）调用——天然无并发写 |
| 事件发布 | 在所有锁之外，基于已拷贝快照 |
| Beat | 只写 lease.mu 内的 lastBeat（读 registry 用读锁，不嵌套 lease.mu） |

## 8. HTTP 层：internal/server

路由（Go 1.22 `ServeMux` 方法路由）与 DTO：

| 路由 | 请求 | 成功响应 |
|---|---|---|
| `POST /v1/ns/instance` | body：RegisterRequest | `{"ok":true}` |
| `DELETE /v1/ns/instance` | body：`{namespace,serviceName,ip,port}` | `{"ok":true}` / 404 |
| `PUT /v1/ns/beat` | 同上（瘦身 key） | `{"ok":true}` / 404 |
| `GET /v1/ns/instance/list` | query：namespace、serviceName、healthyOnly | ListResponse |
| `GET /v1/ns/service/list` | query：namespace、page、pageSize（默认 1/100） | `{"count":n,"services":[…]}` |
| `GET /healthz` | — | `{"status":"UP","node":"solo"}` |

请求/响应 JSON 形状：

```json
{"namespace":"public","serviceName":"order-svc","ip":"10.1.2.3","port":8080,
 "weight":1.5,"metadata":{"zone":"a"}}
```

```json
{"namespace":"public","service":"order-svc","count":2,"healthyCount":1,
 "instances":[{"ip":"10.1.2.3","port":8080,"weight":1.5,"healthy":true,
               "metadata":{"zone":"a"},"registeredAt":"2026-10-14T12:00:00Z"}]}
```

校验规则（集中在 handler 入口，表驱动实现；失败返回 400 + 字段名）：

| 字段 | 规则 |
|---|---|
| namespace | 可省略，默认 `public`；`^[a-zA-Z0-9_-]{1,64}$` |
| serviceName | 必填；`^[a-zA-Z0-9._-]{1,128}$` |
| ip | `net.ParseIP` 非空 |
| port | 1 ~ 65535 |
| weight | 缺省 1.0；区间 (0, 1000] |
| metadata | ≤ 16 项；key ≤ 64 字节、value ≤ 256 字节 |
| body | `http.MaxBytesReader` 64KB；JSON 解码失败 400 |

统一错误体 `{"code":<int>,"message":"<字段/原因>"}`；错误码仅 400（参数）、404（实例/服务不存在）、405（mux 自动）、500（内部，recover 兜底）。中间件链：`recover`（panic → 500 + 堆栈 slog）→ `requestLog`（method/path/status/dur_ms/remote）。优雅退出见 §9。

## 9. 启动与退出：internal/bootstrap

```mermaid
sequenceDiagram
    participant M as main
    participant B as bootstrap.Run
    participant W as WAL
    participant NM as naming.Service
    participant CO as standalone
    participant HT as http.Server

    M->>B: Run(cfg)
    B->>W: OpenWAL(dataDir, sync…)
    B->>NM: naming.New(hbCfg, …)（尚未启动巡检）
    B->>CO: standalone.New(wal, nm)（内部 Replay 恢复）
    B->>NM: Start(ctx)（巡检 ticker）
    B->>HT: ListenAndServe
    Note over B: signal.NotifyContext 等待 SIGINT/SIGTERM
    B->>HT: Shutdown（10s 超时）
    B->>NM: Close（停巡检）
    B->>CO: Close（WAL 强制刷盘关闭）
```

main.go 仅 `cmd.Execute()`；cobra root 挂 `server`、`version` 子命令（`service`/`config`/`user` 子命令随各自里程碑交付）。`Run` 任何一步失败：逆序清理已启动组件后退出非零。

## 10. 确定性守则（M3 预留清单）

M1 必须遵守，否则 M3 Raft 无法直接替换 standalone：

1. `RegisteredAt` 等时间戳在 Propose 侧生成并放入 payload，`Apply` 不读系统时钟；
2. `Apply` 不依赖 map 遍历序：事件与列表返回的实例一律按 Key 排序；
3. `Apply` 是纯内存操作，无随机、无 IO、无外部调用；
4. 重放期间事件抑制（`replaying` 标志），副作用（lease Reset/Remove）重放时照常执行且幂等；
5. 一切内存变更唯一入口是 `Apply`，`Apply` 唯一调用方是一致性层（lease 翻转也不例外，只能 Propose 命令）;
6. `NotLeaderError` 与 WAL `term` 字段已定义，M1 不产生但不得删除；
7. 命令编解码只经 `NewCommand`/`DecodePayload`，payload 为 `json.RawMessage`。

## 11. 测试计划

统一要求：`go test -race`；TTL 类测试注入亚秒参数（如 LeaseTTL=150ms、EvictAfter=300ms、CheckEvery=50ms）。

| 模块 | 用例（函数名建议） | 断言要点 |
|---|---|---|
| storage | `TestWAL_AppendReplay` / `TestWAL_TornTail` / `TestWAL_MidCorruptionFails` / `TestWAL_EmptyOpen` | 追加重放一致；人为半行→截断且余量完好；中部坏行→拒启；空目录可建 |
| standalone | `TestStandalone_ProposeAppliesOnce` / `TestStandalone_RecoverReplays` | 落盘且 Apply 恰一次；同目录重建实例后状态一致、事件未发 |
| naming/registry | `TestApply_IdempotentMatrix` | §7.2 矩阵表驱动：命令 × 三种初态，重复执行两次结果不变、事件次数正确 |
| naming/lease | `TestLease_Transitions` / `TestLease_RenewNotFound` | 亚秒 TTL 下 健康→不健康→摘除 时序与命令产生；Renew 未知 key 报 Err |
| naming/beat | `TestBeat_Revive` | 不健康实例 Beat 后经 MarkHealthy 命令复活 |
| server | `TestHandler_Validation` / `TestHandler_RegisterListDeregister` / `TestHandler_Beat404` | 表驱动校验；注册→列表→注销→404 全链路（httptest） |
| 集成 | `TestRestart_ZombieCleanup` / `TestGracefulShutdown` | 重建后重放一致、僵尸在 EvictAfter 内清理；SIGTERM 后 WAL 完整、Close 不丢数据 |

## 12. 验收脚本与 Makefile

`scripts/accept-m1.sh`（仅依赖 curl + grep；任何一步不符即 exit 非零）：以 `--lease-ttl 1s --evict-after 2s --check-every 200ms` 起 server → 注册 3 实例 → `instance/list` 得 3 → sleep 1.5s → `healthyOnly=true` 得 0 → sleep 1.5s → 列表为空 → 重复注册幂等（list 仍 3）→ kill 并重启 → `/healthz` UP、列表按僵尸语义先有后无。

```make
build:      ; go build -o bin/mini-nacos ./cmd/mini-nacos
test:       ; go test ./... -race -count=1
lint:       ; golangci-lint run
accept-m1: build ; ./scripts/accept-m1.sh
```

## 13. 任务拆解（按依赖序，逐项可提交/可派发）

| # | 任务 | 产出 | 验收口径 |
|---|---|---|---|
| 1 | 仓库骨架 | git init、go.mod、目录树 + 各占位 doc.go、Makefile、.gitignore、cobra root/server/version、`/healthz` | `make build && ./bin/mini-nacos server` 起停正常 |
| 2 | 配置加载 | internal/config 全量 + flags/env 绑定 | 默认值、覆盖优先级、非法值报错三组单测 |
| 3 | WAL | internal/storage 按 §6 | §11 storage 四用例 |
| 4 | 一致性层 | consensus 接口 + standalone（构造即恢复） | §11 standalone 两用例 |
| 5 | naming 状态机 | 类型/payload/registry.Apply/notifier | §11 幂等矩阵用例 |
| 6 | lease 巡检 | leaseManager + Start + Beat 复活路径 | §11 lease/beat 三用例 |
| 7 | Service 门面 + HTTP | 门面方法、5 端点、中间件、DTO/校验 | §11 server 三用例 |
| 8 | bootstrap 联调 | Run 装配 + 优雅退出 + 逆序清理 | §11 两集成用例 |
| 9 | 验收脚本 | scripts/accept-m1.sh | `make accept-m1` 绿 |
| 10 | 文档收尾 | README 快速上手（对应 PRD §7 命令） | 新 clone 者可照跑 |

## 14. 风险

| 风险 | 判断与对策 |
|---|---|
| JSONL WAL 性能上限 | M1 写频仅状态翻转，低；M3 配置量上来再换二进制帧，WAL 三方法接口隔离 |
| 每秒全扫 lease | 1 万实例微秒级；>10 万换时间轮，代码留扩展注释 |
| 重启僵尸实例窗口（≤EvictAfter） | §6 语义已定死，SDK 重注册双保险 |
| cobra 传递依赖 | 接受；`internal/cmd` 隔离，极端可换 stdlib flag 不动他层 |
| gorilla/websocket 选型 | M2 开工前 spike 复核，届时换库成本仅限 ws 包内部 |
