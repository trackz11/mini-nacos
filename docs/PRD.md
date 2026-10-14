# mini-nacos 产品需求文档（PRD）

用 Go 实现一个对标 Nacos 核心能力的轻量级「服务注册中心 + 配置中心」，单二进制包含 server 与 CLI。本文档给本项目开发者阅读，读完可以明确：本期做什么、不做什么、按什么顺序实现与验收。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.1 | 2026-10-14 | zelin | SDK 传输层接口化：WebSocket 为默认实现，gRPC 列为二期可替换实现（5.8） |
| v1.0 | 2026-10-14 | zelin | 初版：第一期范围（注册发现、配置推送、Raft 集群、认证灰度） |

---

## 1. 背景与目标

Nacos 是事实标准，但它体量大：Java 技术栈、独立控制台、多套协议（HTTP 长轮询 / gRPC / UDP）。本项目复刻它的**核心模型**而非全部功能，得到一个单二进制、三节点即可组成集群、内网与学习场景够用的 mini 实现。

本期四大主线：

1. **服务注册中心**：注册、心跳、服务发现、服务保活；
2. **配置中心**：WebSocket 推送、配置热更新、Go SDK；
3. **可靠性与安全底座**：Raft 一致性、持久化、权限认证、灰度发布；
4. **主打能力**：服务注册发现、动态配置监听与推送、简单负载均衡。

### 与 Nacos 的对标与简化

| 维度 | Nacos | mini-nacos |
|---|---|---|
| 形态 | Java 服务端 + 控制台 + 多语言 SDK | Go 单二进制（server + CLI）+ Go SDK |
| 服务发现推送 | UDP（v1）/ gRPC（v2） | WebSocket |
| 配置监听 | HTTP 长轮询 hold ~30s（v1）/ gRPC（v2） | WebSocket 长连接 + MD5 比对（沿用 Nacos 的 md5 变更检测思想） |
| 一致性 | Distro（AP，临时实例）+ JRaft（CP） | 单一 Raft；心跳不进 Raft，走 leader 内存 lease |
| 存储 | Derby / MySQL | WAL 段文件 + Snapshot（重启回放恢复） |
| 认证 | JWT + 完整 RBAC | JWT + 三角色（admin / operator / reader），namespace 粒度 |
| 灰度 | beta 发布 | beta 发布（IP 白名单，语义对齐 Nacos） |
| 负载均衡 | 服务端只给实例列表，LB 在客户端（Ribbon 等） | 同 Nacos：LB 在 Go SDK 内置（加权轮询 / 随机） |
| 实例类型 | 临时实例 + 持久实例（服务端探活） | 仅临时实例（客户端心跳驱动） |

**成功标准**：一个 3 节点集群完整跑通三个场景——服务注册与发现、配置热更新推送、leader 宕机后自动选举且数据不丢。

---

## 2. 术语表

| 术语 | 含义 |
|---|---|
| Namespace | 逻辑隔离单元，本期默认且仅提供 `public`，字段预留 |
| Service | 一个服务的名字，如 `order-svc`，下挂多个实例 |
| Instance | 服务的一个进程实例，由 `serviceName + ip + port` 唯一确定；本期全部为临时实例（ephemeral），生命周期由心跳决定 |
| 心跳 / lease | 客户端周期性上报以续约；服务端为每个实例维护一个内存租约（lease），到期触发状态翻转 |
| dataId / group | 配置的唯一标识：`namespace + group（默认 DEFAULT_GROUP）+ dataId` |
| MD5 | 配置内容的指纹。客户端订阅时携带本地缓存 md5，服务端不一致才推内容，避免重复传输 |
| beta / 灰度 | 配置的预发布版本：仅 IP 白名单内的客户端收到新内容，其余仍收正式版 |
| WAL | Write-Ahead Log，写前日志段文件，Raft 日志的磁盘形态 |
| Snapshot | 状态机全量快照，配合 WAL 截断历史日志，加速重启恢复 |
| Leader / Follower | Raft 角色：Leader 唯一接受写；Follower 接收日志复制 |

---

## 3. 总体架构

```mermaid
flowchart LR
    subgraph client["客户端"]
        SDK["Go SDK：注册、自动心跳、订阅、本地负载均衡"]
        CLI["CLI：运维与调试"]
    end
    subgraph node["mini-nacos server 单节点内部（集群形态见 5.4）"]
        GW["HTTP API：注册、心跳、发布等请求-响应操作"]
        WSG["WebSocket 网关：管理订阅关系、推送变更"]
        AUTH["认证：JWT 签发与校验"]
        NAMING["命名服务：注册表、TTL 巡检、变更通知"]
        CONFIG["配置服务：配置树、监听索引、灰度状态"]
        RAFT["Raft 一致性：选主、日志复制、快照"]
    end
    DISK[("磁盘：WAL 段文件 + Snapshot")]

    SDK --> GW
    CLI --> GW
    SDK <-.-> WSG
    GW --> AUTH
    WSG --> AUTH
    GW --> NAMING
    GW --> CONFIG
    NAMING --> RAFT
    CONFIG --> RAFT
    NAMING -. "实例变更事件" .-> WSG
    CONFIG -. "配置变更事件" .-> WSG
    RAFT --> DISK
```

模块职责与请求路径：**写操作（注册、注销、发布配置……）一律由 Raft Leader 处理并复制到多数派后才应答**；读操作（服务发现、查配置）直接读本节点内存状态，靠 Raft 日志收敛保证秒级最终一致。心跳是唯一的例外——它只更新 Leader 的内存 lease，不进 Raft（心跳量级是每实例每 5 秒一次，进 Raft 会把日志刷爆；这与 Nacos 临时实例「心跳不进一致性协议」的思路一致，只是我们用 Raft 承担它的复制工作）。

三个贯穿全期的设计决策：

| 决策 | 内容 | 理由 |
|---|---|---|
| 心跳与写入分离 | 心跳走 HTTP、只动内存 lease；状态翻转（标记不健康、摘除）才生成 Raft 命令 | 把日志写入频率从「实例数 / 5s」降到「仅状态变化时」 |
| 一致性抽象为接口 | 状态机只依赖 `Consensus` 接口；单机模式 = 单节点直通实现 | M1/M2 可先在单机模式跑通，M3 换成 Raft 不改业务代码；Raft 自研受阻时可退回成熟库 |
| 单机模式不是旁路 | `--cluster` 不填时，一致性层退化为单节点（直接提交），数据仍写 WAL | 单机与集群行为一致（重启可恢复），开发体验平滑 |

---

## 4. 本期范围

| 优先级 | 含义 | 内容 |
|---|---|---|
| P0 | 主链路，无它不成立 | 注册/注销/心跳/TTL 摘除/服务发现、配置发布/查询/删除、WebSocket 订阅与推送、配置热更新、Go SDK（含自动保活与重连、客户端负载均衡）、Raft（选举、复制、快照）、WAL 持久化、单机模式 |
| P1 | 本期要做，靠后实现 | JWT 认证与三角色、配置灰度发布（beta + IP 白名单）、配置历史与回滚、CLI 运维命令全集 |
| P2 | 时间允许则做 | Prometheus metrics、`/healthz` 之外的运维页、Docker Compose 一键三节点 |

**明确不做（Non-goals）**：控制台 Web UI、多语言 SDK、gRPC 传输实现（二期可经 SDK 传输层接口整体替换 WebSocket，见 5.8）、持久实例与服务端探活（TCP/HTTP 健康检查）、配置加密、配置导入导出、集群间 Distro 分片、成员变更（本期集群成员固定为启动配置）、多数据中心、namespace 管理界面。

---

## 5. 功能需求

### 5.0 数据模型

```mermaid
erDiagram
    NAMESPACE ||--|{ SERVICE : "包含"
    SERVICE ||--|{ INSTANCE : "包含"
    NAMESPACE ||--|{ CONFIG : "包含"
    CONFIG ||--|{ CONFIG_REVISION : "保留历史版本"
    USER }o--|| ROLE : "绑定角色"
```

| 实体 | 字段 | 说明 |
|---|---|---|
| Service | namespace、name、metadata | 服务元信息，随首个实例注册自动创建 |
| Instance | serviceName、ip、port、weight（默认 1.0）、metadata、healthy、ephemeral=true | `lastHeartbeatAt` 为 Leader 内存态，**不进 Raft** |
| Config | namespace、group、dataId、content、md5、format（text/yaml/json/properties）、gray、updatedAt | gray 为空表示无灰度 |
| Config.gray | betaContent、betaMd5、ipWhitelist | 同一时刻最多一个 beta 版本（对齐 Nacos beta 语义） |
| ConfigRevision | dataId、content、md5、operator、createdAt | 最近 20 版，回滚的数据来源 |
| User / Role | username、bcrypt(password)；role ∈ {admin, operator, reader} | 角色绑定 namespace，admin 全局 |

### 5.1 服务注册与发现

一个临时实例从注册到消失的生命周期：

```mermaid
stateDiagram-v2
    [*] --> 健康: 注册成功
    健康 --> 不健康: 连续 15s 无心跳
    不健康 --> 健康: 收到心跳
    不健康 --> 摘除: 累计 30s 无心跳
    健康 --> [*]: 客户端主动注销
    摘除 --> [*]
```

三个阈值沿用 Nacos 默认值（5s / 15s / 30s），含义是：SDK 每 **5s** 发一次心跳；**15s** 没收到就把实例标记为不健康（发现接口按参数可过滤）；**30s** 没收到就彻底摘除。三者均可配置。

注册与心跳的完整交互（集群形态）：

```mermaid
sequenceDiagram
    participant S as SDK（内置自动心跳）
    participant L as Leader 节点
    participant F as Follower 节点
    participant D as WAL 磁盘

    S->>L: POST /v1/ns/instance（注册）
    L->>D: 追加 Register 命令
    L->>F: 复制日志，过半即提交
    L-->>S: 注册成功

    loop 每 5 秒
        S->>L: PUT /v1/ns/instance/beat
        L->>L: 仅续约内存 lease，不进 Raft
        L-->>S: ok
    end

    Note over L: TTL 巡检协程发现 lease 到期
    L->>D: 追加 MarkUnhealthy / Evict 命令
    L->>F: 复制日志
    Note over L: 命名服务应用命令，向订阅者广播实例变更
```

心跳打到的若是 Follower，由其转发给 Leader（SDK 无需感知谁是 Leader）。**服务保活**是两侧配合：服务端靠 lease 判活；SDK 在进程存活期间自动续约，断线后自动重连并**重新注册**，因此服务端重启清空注册表后，实例会被 SDK 自动补注册回来。

服务发现两种用法：一次性拉取（`GET /v1/ns/instance/list`，支持 `healthyOnly` 过滤），以及订阅式（SDK 经 WebSocket 订阅，实例上线/下线/健康状态变化时服务端**推送最新实例列表**）。订阅推送链路见 5.2 的 WebSocket 协议。

| API | 方法 | 说明 |
|---|---|---|
| `/v1/ns/instance` | POST | 注册实例，幂等（重复注册按更新处理） |
| `/v1/ns/instance` | DELETE | 注销实例，立即生效 |
| `/v1/ns/instance/beat` | PUT | 心跳续约 |
| `/v1/ns/instance/list` | GET | 查询实例列表（serviceName、healthyOnly） |
| `/v1/ns/service/list` | GET | 服务名列表（分页） |

### 5.2 配置中心与 WebSocket 推送

配置的写操作（发布、删除、灰度）经 Raft 复制；读直接读内存配置树。变更检测沿用 Nacos 的 MD5 思路：**客户端订阅时带上本地缓存的 md5，服务端不一致立即推内容，一致则挂起等变更**——这样重连、漏推都能自动纠正。

```mermaid
sequenceDiagram
    participant S as Go SDK
    participant W as WebSocket 网关
    participant C as 配置服务

    S->>W: 建立 /ws 连接（携带 token）
    S->>W: config.subscribe（dataId + 本地缓存 md5）
    W->>C: 登记监听
    alt 服务端 md5 与客户端不一致
        W-->>S: config.push（最新内容）
        S->>W: ack
    else 一致
        W-->>S: subscribe.ok（静默等待变更）
    end

    Note over C: 发布新配置（或 beta 全量生效）
    C-->>W: 变更事件（携带新 md5）
    W-->>S: config.push（新内容）
    S->>S: 触发用户 OnChange 回调（热更新）
    S->>W: ack
```

断线兜底：WS 层用协议自带 ping/pong 保活，**30s 无 pong 判定断开**并清理订阅；SDK 以指数退避重连（1s 起，上限 30s），重连成功后**重放全部订阅**，靠 md5 比对补齐断线期间的变更。

WebSocket 统一端点 `/ws`，消息为 JSON 文本帧，形状如下（订阅配置）：

```json
{ "type": "config.subscribe", "seq": 7,
  "data": { "namespace": "public", "group": "DEFAULT_GROUP",
            "dataId": "app.yaml", "md5": "e10adc3949ba" } }
```

| type | 方向 | 用途 |
|---|---|---|
| `config.subscribe` / `config.unsubscribe` | C→S | 订阅 / 退订配置（携带本地 md5） |
| `config.push` | S→C | 推送配置内容 + 新 md5 |
| `service.subscribe` / `service.unsubscribe` | C→S | 订阅 / 退订服务实例列表 |
| `service.push` | S→C | 推送最新实例列表 |
| `ack` | C→S | 对 push 的确认 |
| `subscribe.ok` / `error` | S→C | 订阅结果 / 错误 |

同一连接上可混订多个配置与多个服务；`seq` 用于请求-应答配对。服务变更推送复用同一协议，复用同一张「订阅索引 → 连接」表，网关不做协议区分。

| API | 方法 | 说明 |
|---|---|---|
| `/v1/cs/config` | POST | 发布配置（不存在则创建） |
| `/v1/cs/config` | GET | 查询配置内容 |
| `/v1/cs/config` | DELETE | 删除配置并通知订阅者 |
| `/v1/cs/config/beta` | POST | 发布 / 更新 beta 灰度版本 |
| `/v1/cs/config/beta/full` | POST | beta 转正（全量发布） |
| `/v1/cs/config/beta` | DELETE | 放弃 beta |
| `/v1/cs/config/history` | GET | 历史版本列表（P1） |
| `/v1/cs/config/rollback` | POST | 回滚到指定版本（P1） |

### 5.3 灰度发布

灰度仅作用于**配置**（服务流量灰度不做，可用实例 weight 手动模拟，见 5.6）。语义对齐 Nacos beta 发布：一个配置最多存在一个 beta 版本，仅白名单内 IP 的客户端订阅时收到 beta 内容，其余收到正式版。

```mermaid
stateDiagram-v2
    [*] --> 正式版v1: 首次发布
    正式版v1 --> 灰度中: 发布 beta v2（IP 白名单）
    灰度中 --> 正式版v2: 全量发布（beta 转正）
    灰度中 --> 正式版v1: 放弃 beta
    正式版v2 --> 灰度中: 再次发布 beta v3
```

推送给哪个版本由「发起订阅的客户端来源 IP ∈ 白名单」决定；beta 发布与转正时，服务端向**该配置的全部订阅者**各推其应得的版本。白名单为空列表视为灰度未生效。

### 5.4 Raft 一致性与持久化

教学级自研 Raft，规模与边界先说死：**集群固定 3 节点（容忍 1 节点故障），最大支持 5；不做成员变更、不做 pipeline 优化**。写请求只能由 Leader 处理，Follower 收到写请求返回 Leader 地址由 SDK/CLI 重定向重试。

```mermaid
flowchart TB
    subgraph cluster["Raft 集群（3 节点）"]
        L["Leader：唯一接受写、管理日志提交"]
        F1["Follower：接收复制"]
        F2["Follower：接收复制"]
    end
    W["SDK / CLI 写请求"] --> L
    L -- "AppendEntries 复制" --> F1
    L -- "AppendEntries 复制" --> F2
    F1 -. "选举超时则拉票（默认 1~1.5s）" .-> L
    F2 -. "选举超时则拉票" .-> L
    R["SDK 读请求（发现 / 查配置）"] --> F1
```

进入 Raft 状态机的命令（即日志条目类型）：

| 命令 | 触发方 | 说明 |
|---|---|---|
| Register / Deregister | SDK | 实例注册 / 注销，幂等 |
| MarkUnhealthy / MarkHealthy / Evict | Leader TTL 巡检 | lease 到期的状态翻转，需幂等（避免旧 Leader 复活后重复翻转） |
| PublishConfig / DeleteConfig | CLI / SDK | 配置发布与删除 |
| PublishBeta / BetaFullRelease / BetaAbandon | CLI | 灰度三操作 |
| UpsertUser / DeleteUser / GrantRole | CLI（admin） | 认证数据 |

**不进 Raft 的操作**：心跳续约、订阅/退订、推送、全部读请求、配置历史明细（随快照落盘即可）。

持久化磁盘布局：

```text
data/
├── wal/              # Raft 日志段文件，写路径唯一事实来源
│   ├── 000001.log
│   └── 000002.log
└── snapshot/         # 状态机全量快照（日志超过 1 万条时触发）
    └── 000500.snap
```

重启恢复 = 载入最新 snapshot + 重放其后 WAL 增量；日志条目过半节点确认快照后可截断旧段。单机模式数据同样走 WAL（一致性层的单节点直通实现），保证单机重启配置不丢。

### 5.5 权限认证

P1 实现，带总开关（`--auth`，默认关，方便开发）。开启后除 `/healthz`、`/v1/auth/login` 外全部要求认证。

```mermaid
sequenceDiagram
    participant U as SDK / CLI
    participant A as mini-nacos
    U->>A: POST /v1/auth/login（用户名 + 密码）
    A-->>U: JWT（默认 24h 有效）
    U->>A: 业务请求携带 Authorization: Bearer
    A->>A: 本地校验签名与过期，无需查库
    A-->>U: 响应
    U->>A: WS 连接：token 放 URL 查询参数（首帧前校验）
```

| 角色 | 权限 |
|---|---|
| admin | 全部操作，含用户与角色管理 |
| operator | 指定 namespace 内的读写（注册、发布、灰度……） |
| reader | 指定 namespace 内只读（查询、订阅推送） |

首个 admin 账号由 `mini-nacos user init` 创建（或首次开启 auth 时 CLI 引导创建）；密码 bcrypt 存储，token 服务端本地校验签名即可（无状态 JWT，代价是 24h 内无法主动吊销，接受）。

### 5.6 负载均衡

与 Nacos 一致：**服务端只提供实例列表，负载均衡在客户端 SDK 内置**，不给服务端加代理转发。

| 策略 | 说明 |
|---|---|
| 加权轮询（默认） | 按 weight 平滑轮询，weight=0 的实例不参与 |
| 随机 | 加权随机 |

实例健康状态由服务端推送驱动：收到 `service.push` 即整体替换本地列表，不健康实例自动从可选集合消失（或由调用方选择是否过滤）。SDK 对连续调用失败的实例提供**临时摘除**（默认 10s，可配）——这是客户端容错，不回写服务端。

### 5.7 CLI

单二进制 `mini-nacos`，子命令风格：

| 命令 | 说明 |
|---|---|
| `server` | 启动服务端；`--port`（默认 8848）、`--data-dir`、`--node`、`--cluster`、`--auth` |
| `status` | 节点角色、leader、term、commit index |
| `service list / instances / deregister` | 服务查询与手动摘除 |
| `config publish / get / delete / beta / rollback / history` | 配置全生命周期 |
| `user init / create / passwd / grant` | 用户与角色（P1） |
| `version` | 版本信息 |

CLI 本质是对 REST API 的封装（连到 `--server` 指定地址），本身不读写本地数据。

### 5.8 Go SDK

| 包 | API | 说明 |
|---|---|---|
| naming | `Register(serviceName, ip, port, opts)` | 注册并**自动启动心跳协程**；断线自动重连 + 重注册 |
| naming | `Deregister()` | 主动下线并停止心跳 |
| naming | `Subscribe(serviceName, Listener)` | 订阅实例变更，返回 `Picker` |
| naming | `Picker.Pick() (host, port)` | 客户端负载均衡（5.6 策略） |
| config | `Get(dataId)` | 拉取一次 |
| config | `Listen(dataId, OnChange)` | 订阅 + 本地缓存 + 热更新回调；断线重连自动补齐 |
| 公共 | `NewClient(addr, opts)` | 一个客户端一条 WS 连接，token、超时、退避参数在此配置 |

SDK 内部分两层：**会话层**（订阅簿记、md5 比对、回调分发、重连后重放订阅）只依赖统一的 `Transport` 接口与 `Message{type, seq, data}` 信封，不感知具体传输；重连与退避属于传输层，重放哪些订阅属于会话层，二者以重连回调挂钩。M2 默认实现为 WebSocket + JSON；帧语义与 gRPC 的「请求/响应 + 服务端流」一一对应，二期新增 gRPC Transport 实现即可整体替换，SDK 公开 API 与服务端业务代码不变。服务端侧不做传输无关网关：ws 网关是业务模块之上的薄翻译层，未来 gRPC 为并列新增网关，而非改造。

---

## 6. 非功能需求

| 指标 | 目标值 | 备注 |
|---|---|---|
| 单节点注册实例数 | ≥ 10,000 | 全内存注册表 |
| 心跳处理能力 | ≥ 2,000 次/秒 | 不进 Raft，纯内存续约 |
| WebSocket 并发连接 | ≥ 1,000 | 每连接至少订阅 1 项 |
| 配置推送端到端延迟 | < 1s | 发布到 SDK 回调触发，不含客户端断线重连 |
| Leader 故障切换 | < 3s 恢复写入 | election timeout 1~1.5s |
| 重启恢复时间（RTO） | < 10s | 万级日志重放 |
| 配置单条大小上限 | 256 KB | 超限拒绝 |
| 集群规模 | 3 节点起步，上限 5 | 过半可用即可写 |

可观测性（P2）：结构化日志（zap/slog）、`/metrics` Prometheus 指标（实例数、连接数、Raft term/commit、推送延迟分位）、pprof。

---

## 7. 上手示例

部署与使用形态（验收时的操作即长这样）：

```bash
# 单机模式（开发默认）
mini-nacos server --port 8848 --data-dir ./data

# 3 节点集群（三台机器各执行一条）
mini-nacos server --node n1 --cluster n1:8848,n2:8848,n3:8848 --data-dir ./data-n1

# 发布一条配置并查询
mini-nacos config publish --data-id app.yaml --content "replicas: 3"
mini-nacos config get --data-id app.yaml
```

SDK 最小可用程序：

```go
cli, _ := mininacos.NewClient("127.0.0.1:8848")

// 服务注册：SDK 自动心跳保活
_ = cli.Naming().Register("order-svc", "10.1.2.3", 8080)

// 服务发现：订阅变更 + 客户端负载均衡
picker := cli.Naming().Subscribe("user-svc", nil) // 变更自动推送
host, port := picker.Pick()                       // 加权轮询

// 配置：监听热更新
cli.Config().Listen("app.yaml", func(e mininacos.ConfigEvent) {
    fmt.Println("配置已更新:", e.Content)
})
```

等价的裸 HTTP 调用（供非 SDK 用户冒烟）：

```bash
curl -X POST localhost:8848/v1/ns/instance \
  -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.1.2.3","port":8080}'
```

---

## 8. 里程碑与验收

```mermaid
timeline
    title 第一期里程碑
    M0 项目骨架 : 单二进制与 CLI 框架 : 配置加载与日志 : 一致性接口 + 单机存储
    M1 服务注册发现 : 注册注销与心跳 : TTL 摘除 : 实例列表查询
    M2 配置中心与 SDK : 配置发布查询删除 : WebSocket 推送 : Go SDK 热更新与负载均衡
    M3 集群与安全 : Raft 选举与复制 : 持久化恢复 : JWT 认证 : 灰度发布
```

每个里程碑的验收场景（全部可脚本化复现）：

| 里程碑 | 验收场景 |
|---|---|
| M0 | `server` 启动后 `/healthz` 返回 OK；`version`、`status` 可用；重启进程后已写入数据不丢 |
| M1 | 注册 3 实例后 `instance/list` 返回 3；kill 实例进程，15s 后 `healthy=false`，30s 后从列表消失；主动注销立即消失；重复注册幂等 |
| M2 | SDK `Listen` 的回调在发布后 1s 内收到新内容；删除配置触发删除通知；断网 30s 再恢复，SDK 自动重连并拿到最新配置；服务端重启后配置仍在、SDK 自动重注册；`picker.Pick()` 按 weight 分布 |
| M3 | 3 节点集群：写请求打到 Follower 被重定向；kill leader 后 3s 内新 leader 产生且可写，旧 leader 回归后数据追平；节点重启经 snapshot+WAL 恢复一致；beta 发布后白名单 IP 收新配置、其余收旧配置，全量后一致；未带 token 请求返回 401，reader 角色发布返回 403 |

---

## 9. 风险与开放问题

| 风险 | 应对 |
|---|---|
| 自研 Raft 正确性风险（选举边界、日志回退、快照截断） | 业务只依赖 `Consensus` 接口；M1/M2 用单机实现跑通；M3 若自研受阻，接口之下可切换 hashicorp/raft 兜底 |
| WS 推送在大量订阅下产生惊群 | 订阅索引按 dataId/serviceName 分组、批量事件合并、单连接写串行化 |
| 心跳与 Raft 写竞争导致注册表抖动（如旧 Leader 复活重复翻转状态） | 所有状态翻转命令设计为幂等，状态机应用时按 term+时钟兜底判断 |
| 范围蔓延（控制台、多语言、探活都想加） | Non-goals 白纸黑字，二期再议 |

开放问题（不阻塞开工，实现中定夺或拍板）：

1. **心跳通道**：本 PRD 定为 HTTP（无状态、curl 可测、不与 WS 连接生命周期绑定）；是否改为复用 WS 连接以省一条链路？
2. **namespace**：本期仅 `public` 且字段预留，是否需要 CLI 级的多 namespace 管理？
3. **配置校验深度**：默认只校验大小与 md5，不解析 YAML 语法，是否需要格式校验？
4. **Docker Compose 三节点一键集群**：建议纳入 P2，M3 验收会方便很多，是否提级？
