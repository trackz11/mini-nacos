# M2 实现规格：配置中心、WebSocket 推送与 Go SDK

本文是 PRD 里程碑 M2 的实现级规格，标准与 design-m1.md v2.0 一致：完整类型与函数签名、帧协议与字节形态、幂等矩阵、并发规则、测试矩阵与任务拆解。读者：本项目实现者——本文自包含，按 §13 任务表逐项实现。前置：M1 全部产出（consensus/WAL/standalone/naming/server/bootstrap）已合入。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.3 | 2026-10-14 | zelin | 实现落地备注：server 中间件的 statusRecorder 需显式转发 Hijack（WS 升级依赖，全栈集成测试抓到）；SDK 配置访问器定名 `Config()`；Picker 同时排除不健康实例 |
| v1.2 | 2026-10-14 | zelin | 内容指纹由 MD5 改为 SHA-256、字段统一更名 digest（安全约束禁用弱哈希；仅变更检测用途，比对语义不变，全文 md5 字样按此理解） |
| v1.1 | 2026-10-14 | zelin | 增加 §5.3 存储后端可替换性预留：云端主存储切换的两条路线与本期实现纪律 |
| v1.0 | 2026-10-14 | zelin | 初版：命令路由、configsvc、WS 网关帧协议与连接管理、SDK Transport/会话分层、CLI 扩展、测试与任务拆解 |

---

## 1. 范围

M2 交付四块：

1. **配置中心**：发布/查询/删除/列表（REST），MD5 变更检测，配置数据经 WAL 持久化；
2. **WebSocket 网关**：统一端点 `/ws`，承载配置监听与服务实例订阅两类推送；
3. **Go SDK**（`sdk/`）：注册 + 自动心跳 + 自动重注册、服务订阅 + 客户端负载均衡、配置 Get/Listen 热更新、断线退避重连与订阅重放；
4. **CLI 扩展**：`config`、`service` 命令族。

不做（M3）：灰度发布（beta）、JWT 认证（`/ws` 与 REST 本期无鉴权）、配置历史与回滚、gRPC Transport。

## 2. 新增依赖与选型

| 关注点 | 选择 | 说明 |
|---|---|---|
| WebSocket | `github.com/gorilla/websocket` | M1 已定选型，本期引入；服务端与 SDK 共用 |
| MD5 | 标准库 `crypto/md5` | 变更检测指纹，非安全用途 |
| SDK 序列化 | 标准库 `encoding/json` | 帧协议即 JSON 文本帧，Codec 只留接口（PRD §5.8） |

SDK 纪律（沿用 PRD）：`sdk/` 不 import `internal/**`，只依赖 HTTP/WS 公开协议，类型在 SDK 内自定义。

## 3. 总体架构

```mermaid
flowchart TB
    subgraph sdkbox["Go SDK（sdk/）"]
        U["用户代码：Listen / Subscribe / Picker"]
        SESS["会话层：订阅簿记、md5 比对、回调分发、重连重放"]
        TR["Transport 接口 + Message 信封"]
        WSI["WS 实现：gorilla 客户端 + 退避重连"]
        HC["HTTP 客户端：注册/心跳/Get"]
    end
    subgraph srv["mini-nacos server"]
        CS["REST：/v1/cs/* 配置 CRUD"]
        NS["REST：/v1/ns/*（M1 已有）"]
        GW["internal/ws 网关：/ws 订阅索引 + 推送"]
        CFG["internal/configsvc：配置树 / md5 / 事件"]
        NM["internal/naming（M1 已有）"]
        RTR["consensus.Router：按命令类型分发"]
        CON["consensus/standalone（M1 已有）"]
    end
    DISK[("WAL：naming + config 共用一条日志")]

    U --> SESS --> TR --> WSI -.->|WS| GW
    U --> HC -.->|HTTP| CS
    HC -.-> NS
    CS --> CFG
    GW --> CFG
    GW --> NM
    CFG --> RTR
    NM --> RTR
    RTR --> CON --> DISK
```

与 M1 的关键差异：一致性层之上出现**两个业务状态机**（naming、configsvc），由新增的 `Router` 按命令类型分发到各自模块；两个模块的事件（实例变更、配置变更）都汇入 WS 网关，网关按订阅索引推送。**WAL 仍是一条日志**——naming 与 config 的命令共用同一 index 序列，恢复顺序天然一致。

## 4. 命令路由：consensus 扩展与 Router

### 4.1 新增命令（internal/consensus/consensus.go）

```go
const (
    CmdPublishConfig CommandType = "PublishConfig"
    CmdDeleteConfig  CommandType = "DeleteConfig"
)
```

M3 的灰度/用户命令届时再加，不提前占位。命令全集变为 7 种：Register/Deregister/MarkUnhealthy/MarkHealthy/Evict（→naming）+ PublishConfig/DeleteConfig（→configsvc）。

### 4.2 Router（internal/consensus/router.go，纯路由无业务）

```go
// Router 把一条 WAL 日志按命令类型分发给对应业务状态机；
// 它自己是 consensus.StateMachine，交给一致性层驱动。
type Router struct { /* handlers map[CommandType]StateMachine */ }
func NewRouter() *Router
func (r *Router) Register(ct CommandType, sm StateMachine)
func (r *Router) Apply(cmd Command) error // 未知类型：naming/configsvc 都返回错误
// BeginReplay/EndReplay：转发给所有实现了该接口的子状态机（事件抑制）
func (r *Router) BeginReplay()
func (r *Router) EndReplay()
```

bootstrap 装配顺序变为：`OpenWAL → naming.New → configsvc.New → router.Register(各命令族) → standalone.New(nodeID, wal, router) → 各模块 BindConsensus → Start 巡检 → HTTP+WS`。注意 BindConsensus 要绑到**两个模块**（各自的写路径独立 Propose），而 Router 只管应用侧。

## 5. 配置中心：internal/configsvc

### 5.1 模型与命令 payload

```go
type Key struct{ Namespace, Group, DataID string } // Group 默认 DEFAULT_GROUP
func (k Key) String() string                       // "ns#group#dataId"

type Config struct {
    Namespace, Group, DataID string
    Content                   string
    MD5                       string // md5(Content) hex，Apply 前由门面计算
    Format                    string // text|yaml|json|properties，默认 text
    UpdatedAt                 time.Time // Propose 侧生成（§10 沿用，Apply 不读时钟）
}

type PublishPayload struct{ Config Config }
type DeletePayload  struct{ Key Key }

var ErrConfigNotFound = errors.New("config not found")
```

### 5.2 门面与幂等矩阵

```go
func New(logger *slog.Logger) *Service // 实现 StateMachine + BeginReplay/EndReplay
func (s *Service) BindConsensus(cons consensus.Consensus) // 同 naming 模式，仅一次
func (s *Service) Publish(ctx context.Context, in PublishInput) error // MD5/UpdatedAt 在此生成
type PublishInput struct{ Namespace, Group, DataID, Content, Format string }
func (s *Service) Delete(ctx context.Context, key Key) error // 不存在 → ErrConfigNotFound
func (s *Service) Get(ns, group, dataID string) (Config, error)
func (s *Service) List(ns string, offset, limit int) ([]Key, int) // dataId 排序
func (s *Service) Subscribe(fn func(ConfigChangedEvent))
type ConfigChangedEvent struct{ Namespace, Group, DataID, MD5 string } // 不带内容，推送时再取
```

Apply 幂等矩阵（事件规则与 naming 相同：真实变化才发、重放期间不发）：

| 命令 \ 初态 | 配置不存在 | 存在且 md5 相同 | 存在且 md5 不同 |
|---|---|---|---|
| PublishConfig | 插入 + 事件 | **no-op（不发事件）** | 覆盖 + 事件 |
| DeleteConfig | no-op | 删除 + 事件 | 删除 + 事件 |

「同 md5 no-op」是防抖关键：重复发布相同内容不会触发全量推送。事件只带 md5 不带内容，网关推送时再 `Get` 取全量（避免事件队列放大内存）。

### 5.3 存储后端可替换性（预留，本期不实现）

现状是「日志即存储」：配置树由 WAL 重放重建，无独立存储文件。未来切换到外部存储走**新增适配代码**，有两条路线：

| 路线 | 做法 | 适用 |
|---|---|---|
| 换本地引擎 | `storage.WAL`（Append/Replay/LastIndex 窄接口）下替换为 bbolt/SQLite 等本地实现 | 仅本地引擎；**云端不适用**——一致性日志要求低延迟同步持久化，M3 Raft 选举/恢复假设日志在本地 |
| 主存储外移（Nacos 模式） | 把内存配置树抽成 `ConfigStore` 接口（Get/GetAll/Upsert/Delete）：云端实现 = 启动全量加载 + 发布先写云端、成功后提交 Publish 命令收敛各节点内存与推送；本地实现 = 现状（WAL 重放） | MySQL / 对象存储 / 云端配置服务 |

约束：事件、md5、推送协议一律留在 configsvc 门面层，不进 Store——换后端不影响 WS 帧协议与 SDK。写路径双写的失败语义（云端成功才算发布成功）届时随适配器一起定义。

**本期实现纪律**（保证两条路线始终开着）：配置树 map 只允许 configsvc 内部访问；handler 与 WS 网关只调门面方法；WAL 命令继续作为多节点收敛与推送的唯一通道。

## 6. WebSocket 网关：internal/ws

### 6.1 协议（帧信封与类型表）

统一端点 `GET /ws`（M3 加 token 查询参数校验），消息为 JSON 文本帧，信封与 SDK Transport 完全一致：

```json
{ "type": "config.subscribe", "seq": 7,
  "data": { "namespace": "public", "group": "DEFAULT_GROUP", "dataId": "app.yaml", "md5": "e10adc…" } }
```

| type | 方向 | data 形状 | 语义 |
|---|---|---|---|
| `config.subscribe` | C→S | `{namespace, group, dataId, md5?}` | 订阅；md5 与服务端不一致时立即推 |
| `config.unsubscribe` | C→S | `{namespace, group, dataId}` | 退订 |
| `config.push` | S→C | `{namespace, group, dataId, md5, content}` | 配置内容推送（直接带内容，省一次拉取） |
| `service.subscribe` | C→S | `{namespace, serviceName}` | 订阅实例列表 |
| `service.unsubscribe` | C→S | `{namespace, serviceName}` | 退订 |
| `service.push` | S→C | `{namespace, serviceName, instances:[…同 REST DTO…]}` | 全量实例列表 |
| `subscribe.ok` | S→C | `{echoType}` | 订阅登记确认 |
| `error` | S→C | `{code, message}` | 帧级错误（不断连接） |
| `ack` | C→S | `{seq}` | 对 push 的确认（本期仅统计，不重试） |

`seq` 用于请求-应答配对；订阅推送（服务端主动推）`seq` 置 0。实例 DTO 与 REST `/v1/ns/instance/list` 完全同形（ip/port/weight/healthy/metadata/registeredAt），SDK 侧自定义同形结构体、不 import server 包。

### 6.2 订阅与推送时序

```mermaid
sequenceDiagram
    participant S as SDK 会话层
    participant G as WS 网关
    participant C as configsvc
    S->>G: config.subscribe(dataId, md5=本地)
    G->>G: 登记订阅索引
    G->>C: Get(dataId)
    alt 服务端 md5 ≠ 客户端 md5（或客户端未带）
        G-->>S: config.push(最新内容)
        S->>G: ack
    else 一致
        G-->>S: subscribe.ok（静默等待变更）
    end
    Note over C: Publish 落地（md5 变化）
    C-->>G: ConfigChangedEvent(md5)
    G->>G: 查索引 → 逐连接投递 outbound
    G-->>S: config.push(新内容)
    S->>S: md5 与本地相同则忽略（幂等），不同则触发 OnChange
    S->>G: ack
```

service.subscribe 同构：登记后立即推当前实例列表快照，之后每次 `naming.ChangeEvent` 推全量列表。**先登记索引、再取快照推送**——顺序反了会丢事件；顺序这样选则可能重复推送，由客户端 md5/全量覆盖幂等消化（重复无害，丢失需重连兜底）。

### 6.3 连接管理

每条连接两个 goroutine + 一个有界 outbound 通道：

```mermaid
flowchart LR
    RP["readPump<br/>SetReadLimit 64KB<br/>pong 刷新读 deadline"] --> DEC["帧解析/校验"]
    DEC --> IDX["订阅索引<br/>configSubs / serviceSubs<br/>map[key]→map[connID]"]
    IDX -- 事件投递 --> OB["outbound chan<br/>容量 256"]
    WP["writePump<br/>串行写 + 25s ping"] <--> OB
    OB -- 满 --> DROP["关闭该连接<br/>客户端重连后重放订阅"]
```

规则表：

| 规则 | 值/行为 |
|---|---|
| 保活 | 服务端 25s ping，30s 无 pong 判死；读 deadline 随 pong 刷新 |
| 读限制 | `SetReadLimit(64KB)`（客户端上行只有订阅帧，远小于配置上限） |
| 慢消费者 | outbound 缓冲 256；**满则断开该连接**（不丢帧不阻塞别人），客户端靠重连 + md5 重放补齐 |
| 写并发 | 单连接只有 writePump 一个写者；所有投递只往 channel 发 |
| 连接关闭 | readPump 退出 → 从全部订阅索引摘除 → close(outbound)；`Gateway.Close()` 断开全部（bootstrap 退出序第一位） |
| 广播 | configsvc/naming 事件回调里只做「查索引 → 非阻塞投递」，不做序列化重活（content 在此步 Get，规模内可接受） |

## 7. HTTP API 扩展：internal/server

新增三条路由（复用既有中间件与错误体）：

| 路由 | 请求 | 成功响应 |
|---|---|---|
| `POST /v1/cs/config` | body：`{namespace?, group?, dataId, content, format?}` | `{"ok":true}` |
| `GET /v1/cs/config` | query：namespace、group、dataId | 完整 Config JSON |
| `DELETE /v1/cs/config` | query 同上 | `{"ok":true}` / 404 |
| `GET /v1/cs/config/list` | query：namespace、page、pageSize | `{"count":n,"items":[{namespace,group,dataId,md5,updatedAt}]}` |

校验：dataId `^[a-zA-Z0-9._-]{1,256}$`；group 缺省 `DEFAULT_GROUP`、`^[a-zA-Z0-9_-]{1,64}$`；format ∈ {text,yaml,json,properties}；content ≤ 256KB（UTF-8 长度按字节）。`server.New` 签名扩展为接收 `*configsvc.Service` 与 `http.Handler`（WS 网关），挂 `GET /ws`。

## 8. Go SDK（sdk/，package mininacos）

### 8.1 分层与 Transport 定稿

```mermaid
flowchart TB
    U["用户代码"] --> NAM["Naming / ConfigAPI（门面）"]
    NAM --> SESS["会话层 Session：订阅簿记、md5 去重、回调分发、重连重放"]
    SESS --> TR["Transport 接口（PRD §5.8 定稿）"]
    TR --> WS["wsTransport：重连退避 + ping + OnReconnect"]
    NAM --> HC["HTTP 客户端"]
```

```go
// sdk/transport/transport.go —— 唯一传输抽象；gRPC 二期在此接口下加实现
type Message struct {
    Type string          `json:"type"`
    Seq  uint64          `json:"seq"`
    Data json.RawMessage `json:"data"`
}
type Transport interface {
    Dial(ctx context.Context) error // 建连；成功后 Recv 可用
    Send(m Message) error
    Recv() <-chan Message // 服务端推送与应答共用一条入站通道
    OnReconnect(fn func()) // 重连成功回调；会话层在此重放订阅
    Close() error
}
```

wsTransport 行为：指数退避重连（1s 起、×2、上限 30s、±20% 抖动防惊群）；每 20s ping；连接维持一个读 goroutine 解析帧入 channel；重连成功后调用全部 OnReconnect 回调。**重连在 Transport 内部**（连接是传输层的事），**重放订阅在会话层**（语义是它的事）。

### 8.2 会话层

```go
// sdk/session/session.go
type Session struct{ /* configSubs map[dataKey]localMD5 / serviceSubs; seq 分配; 回调表 */ }
func (s *Session) SubscribeConfig(ns, group, dataID, localMD5 string, cb func(ContentEvent)) error
func (s *Session) SubscribeService(ns, serviceName string, cb func([]Instance)) error
func (s *Session) UnsubscribeConfig / UnsubscribeService
func (s *Session) replayAll() // OnReconnect 时重放全部订阅（带本地 md5，触发服务端差异推送）
func (s *Session) run(ctx)   // 消费 Recv()，按 type 分发：push → md5 去重 → 回调；ack/error 统计
type ContentEvent struct{ Namespace, Group, DataID, Content, MD5 string }
```

### 8.3 门面 API

```go
// sdk/mininacos/client.go
func NewClient(addr string, opts ...Option) (*Client, error) // addr 如 "127.0.0.1:8848"
// Option：WithNamespace(默认 public)、WithHeartbeatInterval、WithBackoff、WithPicker(PickerRoundRobin|PickerRandom)
func (c *Client) Close() error // 尽力注销全部已注册实例（500ms 上限）、停心跳、关 Transport

// sdk/mininacos/naming.go
func (n *Naming) Register(ctx, serviceName, ip string, port int, opts ...RegisterOption) error
// RegisterOption：WithWeight、WithMetadata —— 注册后启动心跳协程（默认 5s）；
// Beat 收 404 → 自动重注册（PRD §7.5 语义）
func (n *Naming) Deregister(ctx, serviceName, ip string, port int) error // 停对应心跳
func (n *Naming) Subscribe(ctx, serviceName string, onChanged func([]Instance)) (*Picker, error)
// 订阅即推快照：返回的 Picker 立刻可用；onChanged 可为 nil
func (p *Picker) Pick() Instance                          // 加权轮询（默认）或随机
func (p *Picker) ReportFailure(inst Instance)             // 连续失败临时摘除该实例 10s

// sdk/mininacos/configapi.go
func (c *ConfigAPI) Get(ctx, namespace, group, dataID string) (Config, error) // HTTP 单次拉取
func (c *ConfigAPI) Listen(namespace, group, dataID string, onChange func(ContentEvent)) error
// 重复 Listen 同一 dataId：替换回调并重放订阅
```

参数默认值表（均可经 Option 覆盖）：

| 参数 | 默认 | 说明 |
|---|---|---|
| HeartbeatInterval | 5s | 注册后的心跳周期 |
| Reconnect 退避 | 1s 起 / ×2 / 上限 30s / ±20% 抖动 | |
| Ping 周期 | 20s | 配合服务端 30s pong 超时 |
| PickFailCooldown | 10s | ReportFailure 后实例临时不参与 Pick |

### 8.4 断线重连全时序

```mermaid
sequenceDiagram
    participant App as 用户代码
    participant S as Session
    participant T as wsTransport
    participant G as 服务端
    Note over T,G: 连接断开（网络抖动/服务端重启）
    T->>T: Recv 关闭，进入退避 1s(±20%)
    App->>App: 回调照常，用本地缓存（Picker/上次配置）
    T->>G: 重连 + 升级 /ws
    T->>S: OnReconnect
    S->>G: 重放全部 config.subscribe(带本地 md5) + service.subscribe
    G-->>S: 差异项 config.push / service.push（md5 相同项静默）
    S->>App: OnChange 触发（仅内容真变）
```

## 9. CLI 扩展（internal/cmd）

新增 `--server` 全局 flag（默认 `127.0.0.1:8848`），CLI 是 REST 的薄封装：

| 命令 | 参数 | 说明 |
|---|---|---|
| `config publish` | `--data-id --content \| --file --group --namespace --format --server` | 发布 |
| `config get` / `config delete` / `config list` | 同上子集 | 查询/删除/列表 |
| `service list` | `--server --namespace` | 服务名列表 |
| `service instances` | `--service --healthy-only --server` | 实例列表 |

## 10. 确定性守则（沿用 + 新增）

沿用 design-m1 §10 全部七条。新增：

1. configsvc 的 `MD5/UpdatedAt` 在 Propose 侧（Publish 门面）计算，Apply 不读时钟、不做 hash 之外的 IO；
2. `ConfigChangedEvent` 只携带 md5，内容在推送时现取，避免事件对象长期持有大字符串；
3. Router 对未知命令返回错误（standalone 会 panic fail-fast），新增命令必须同步登记 Router，否则启动期冒烟即暴露。

## 11. 测试矩阵

| 模块 | 用例 | 断言要点 |
|---|---|---|
| consensus/router | `TestRouter_DispatchAndUnknown` | 按 type 分发到正确子机；未知类型报错；Begin/EndReplay 转发两个子机 |
| configsvc | `TestConfigApply_Matrix` | 插入/同 md5 no-op 无事件/覆盖发事件/删除；`TestConfigSvc_Recover`：同目录重建重放一致 |
| ws 网关 | `TestWS_ConfigSubscribePush` | 真实 upgrade（httptest + gorilla 拨号）：订阅带旧 md5 → 立即 push；Publish → 1s 内收到新 push；重复 md5 的 push 被客户端忽略逻辑在 SDK 测 |
| ws 网关 | `TestWS_ServiceSubscribePush` | 订阅服务 → 立即收到快照；注册新实例 → 收到全量列表 |
| ws 网关 | `TestWS_SlowConsumerDisconnect` | 订阅者不读，触发超过缓冲 → 连接被断开且索引清空 |
| ws 网关 | `TestWS_UnsubscribeAndClose` | 退订后不再收到；Gateway.Close 断开全部 |
| sdk/transport | `TestTransport_ReconnectAndReplay` | 本地起可关闭的 WS 服务：断开后按退避重连，OnReconnect 恰好一次 |
| sdk/session | `TestSession_MD5Dedup` | 相同 md5 的重复 push 不触发回调 |
| sdk/naming | `TestNaming_AutoHeartbeatAndReregister` | 短 TTL 服务端：心跳维持健康；手动删除实例后下一次 Beat 404 → 自动重注册恢复 |
| sdk/naming | `TestPicker_WeightedRR` | weight 2:1 的两实例，300 次 Pick 分布 ≈ 2:1（容差）；失败摘除 10s 生效 |
| sdk/config | `TestConfigListen_HotUpdate` | Listen 后 Publish v2 → 回调 1s 内收到新内容 |
| 集成 | `TestM2_RestartReconnect` | 全栈：SDK 在跑时重启 server → SDK 自动重连并拿到最新配置与实例列表 |

时序类用例一律 `eventually` + 3s 超时模式（M1 已有 helper 风格），禁止裸 sleep 断言。

## 12. 示例与验收脚本

`examples/subscriber/main.go`：连接 → Listen 一个 dataId + Subscribe 一个服务 → 把每次事件打印成 `CONFIG <dataId> md5=<..>` / `SERVICE <name> count=<n>` 单行（供脚本 grep）。`scripts/accept-m2.sh`（依赖 curl + go run）：

1. 起 server（短 TTL）；`mini-nacos config publish --data-id app.yaml --content v1`；
2. 后台 `go run ./examples/subscriber`，等待其输出 `CONFIG app.yaml`（含 v1 的 md5）；
3. `config publish` v2 → 2s 内 subscriber 打印新 md5 行；
4. 注册两个实例 → subscriber 输出 `SERVICE order-svc count=2`；kill 一个（停心跳）→ 输出 count=1；
5. 重启 server → subscriber 自动重连并重新输出最新配置与 count=0（僵尸清理后）；
6. 全部 grep 命中则 `PASS: accept-m2`。

Makefile 增加 `accept-m2: build` 目标。

## 13. 任务拆解（依赖序，逐项可提交）

| # | 任务 | 产出 | 验收口径 |
|---|---|---|---|
| 1 | 命令扩展 + Router | consensus 新常量、router.go、bootstrap 改装配（两模块注册） | §11 router 用例；M1 全量测试不回归 |
| 2 | configsvc | 模型/Apply 矩阵/事件/Get/List | §11 configsvc 两用例 |
| 3 | REST 扩展 | /v1/cs/* 四路由 + 校验 + server.New 签名改造 | httptest 表驱动（同 M1 风格） |
| 4 | WS 网关 | 帧协议、连接管理、订阅索引、事件接线、Close | §11 ws 四用例 |
| 5 | SDK transport + session | Transport 接口、wsTransport、Session 重放 | §11 transport/session 用例 |
| 6 | SDK naming | 注册/心跳/重注册/Picker | §11 naming 两用例 |
| 7 | SDK config + Client 组装 | Get/Listen/NewClient/Close | §11 listen 用例 |
| 8 | CLI 扩展 | config/service 命令族 + --server flag | 手工/脚本冒烟（accept-m2 内覆盖） |
| 9 | 示例 + 验收 | examples/subscriber、accept-m2.sh、Makefile、README | `make accept-m2` 绿 |
| 10 | 集成收尾 | §11 TestM2_RestartReconnect + 全量回归 | `make test` 全绿 |

## 14. 风险

| 风险 | 判断与对策 |
|---|---|
| gorilla/websocket 维护状态 | 库已恢复维护且 API 稳定；若生变，ws 包与 sdk/transport 内部替换，帧协议不动 |
| 事件洪泛（每事件全量广播到订阅者） | M2 规模（1k 连接）内可接受；M3 若需要再做合并/去重（帧内已有 md5 幂等基础） |
| WS 测试时序 flakiness | 统一 eventually + 宽松超时；服务端断言只看「最终收到」不看顺序 |
| SDK 重连风暴 | 退避 + 抖动；服务端慢消费者断开策略兜底 |
| 先登记后快照导致重复推送 | 客户端 md5/全量覆盖幂等，重复无害（§6.2 已定序） |
