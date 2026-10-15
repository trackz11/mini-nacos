# design-m9：Java SDK（mini-nacos-client）

把 Go SDK 的客户端能力全集带到 JVM：一个独立 Maven 工程（`sdk/java`），只依赖公开 HTTP/WS 协议，功能与 Go SDK 一一对应，并新增 Spring / Spring Boot 装配支持。**服务端零改动。**

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.1 | 2026-10-16 | zelin | 新增 examples/java 四种接入方式示例（纯 Java ×2 / Boot / 纯 Spring），全部过真机联调 |
| v1.0 | 2026-10-15 | zelin | 初版：功能对标清单、选型、包结构、线程模型、Spring 装配与测试策略 |

## 1. 目标与范围

- **做**：Go SDK 的全部功能（传输 / 会话 / 配置 / 服务发现 / 容灾快照 / TLS / 多地址容错），加上 Spring Boot 自动装配与纯 Spring 注解装配两个装配点。
- **不做**：服务端任何改动；gRPC 传输（契约接口已预留，二期在 `Transport` 接口下替换）；发布 Maven Central（协议稳定后再拆独立仓库发版）。
- **语义不变量**：一个客户端一条 WebSocket，配置订阅、服务订阅、ack 全部多路复用；断线重连后自动重放订阅并按 digest 差异补推。与 Go SDK、服务端网关（`internal/ws/gateway.go`）的行为完全同构。

## 2. Go SDK 能力清单与 Java 对应

| # | 能力 | Go 实现（参照） | Java 对应 |
|---|---|---|---|
| 1 | 传输契约 | `transport.Transport` 接口：Dial/Send/Recv/OnReconnect/Close | `Transport` 接口：dial/send/incoming()/onReconnect/close |
| 2 | 帧信封 | `Message{type, seq, data}` 与服务端 §6.1 帧协议一致 | `Message`（Jackson，data 为 `JsonNode`） |
| 3 | 多地址轮换 | `Servers`：primary + backups，环形 Rotate | `Servers`（同语义） |
| 4 | WS 传输 | gorilla/websocket；单条连接、重连内部化 | `WebSocketTransport`：JDK `java.net.http.WebSocket`，零第三方传输依赖 |
| 5 | 指数退避重连 | 1s 起 ×2 封顶 30s，±20% 抖动；连接成功粘住当前地址 | 同参数；抖动用 `ThreadLocalRandom` |
| 6 | 保活 | 20s ping；读空闲 3×ping 断连换触发重连；服务端 ping 回 pong | ping 走 `sendPing`；空闲检测用 lastActivity 时间戳 + 定时检查 |
| 7 | 鉴权/加密 | token 走 `?token=` query 与 `Authorization: Bearer`；TLSClientConfig → wss/https | 同语义；`SSLContext`（可由 PEM CA 构建）→ wss/https |
| 8 | 会话订阅簿记 | `Session`：config/service 订阅表、回调锁外分发 | `Session`：单分发线程消费入站队列 |
| 9 | digest 幂等去重 | push 到达时与本地 digest 比对，相同不回调 | 同语义 |
| 10 | 重连重放 | `replayAll`：全部订阅带当前 digest 重发，服务端差异补推 | 同语义（onReconnect 钩子） |
| 11 | ack | 每条 push 回 `{seq}` ack 帧 | 同语义 |
| 12 | 配置 API | `ConfigAPI`：Get（HTTP）/ Listen / Unlisten（经会话） | `ConfigService` 接口 + 默认实现 |
| 13 | 注册与心跳 | `Naming.Register`：POST 实例 + 周期 5s `PUT /v1/ns/beat`；404 自动重注册；重复注册先停旧心跳 | `NamingService.register/deregister`；心跳走共享 scheduler |
| 14 | 服务订阅 + 负载均衡 | `Subscribe` 返回 `Picker`：平滑 WRR（nginx 风格）/ 加权随机；失败冷却 10s；列表整体替换保留 WRR 状态 | `Picker` 同算法同参数；`pick()` 返回 `Optional<Instance>` |
| 15 | HTTP 容错 | 网络错误或 503 → 换下一地址重试一次；404 → ErrNotFound 不重试；响应体 1MB 上限 | 同语义；404 → `NotFoundException`，其他非 2xx → `HttpStatusException` |
| 16 | 容灾快照 | `CacheStore` 契约 + 文件实现：`mininacos-failover.json`、0600、tmp+rename 原子写、500ms 防抖、损坏忽略 | `CacheStore` 接口 + `FileCacheStore`（POSIX 权限尽力而为） |
| 17 | 快照播种 | 启动加载快照；订阅命中立即 FromCache 回调；服务端 digest 相同不重复回调 | 同语义 |
| 18 | 降级启动 | `WithFailoverCache`：首连失败不报错，后台退避重连追平 | `failoverCacheDir` 开启后同语义 |
| 19 | 优雅关闭 | 停心跳 → 尽力注销全部（500ms 上限）→ 关会话/传输 → flush 快照 | `MiniNacosClient.close()` 同顺序 |
| 20 | Spring 装配 | —（Go 无） | Boot 3 自动装配 + 纯 Spring `@EnableMiniNacos` |

## 3. 总览

```mermaid
flowchart TB
    APP[业务应用] --> CLIENT
    subgraph MAVEN["Maven 工程 io.github.zelinw:mini-nacos-client"]
        CLIENT["门面 MiniNacosClient<br/>create / close 生命周期"]
        NS["NamingService<br/>注册 · 心跳 · 订阅"]
        CS["ConfigService<br/>Get · Listen"]
        PICK["Picker<br/>平滑WRR / 加权随机 / 失败冷却"]
        HTTP["HttpApi<br/>REST + 多地址容错"]
        SESS["Session 会话层<br/>订阅表 · digest去重 · 重放 · 播种"]
        FC["FileCacheStore<br/>容灾快照（防抖落盘）"]
        TRP["WebSocketTransport<br/>重连 · 退避 · ping/空闲"]
        SPRING["Spring 装配<br/>AutoConfiguration · Properties"]
        SPRING -->|"构造 ClientConfig"| CLIENT
        CLIENT --> NS & CS
        NS --> PICK
        NS & CS --> HTTP & SESS
        SESS --> TRP
        SESS -.快照读写.-> FC
    end
    TRP -. "ws/wss 多路复用" .-> SRV
    HTTP -. "http/https" .-> SRV
    SRV["mini-nacos 服务端"]
```

所有订阅共用一条 WebSocket；HTTP 只承担一次性读写（拉配置、注册、心跳），长链路全部在 WS 上。这个形状与 Go SDK 完全一致，Java 侧只是换了实现载体。

## 4. 选型与理由

| 关注点 | 选择 | 理由 |
|---|---|---|
| 语言基线 | Java 17（release 17） | Spring Boot 3 的最低线；本机 JDK 24 向后兼容 |
| WebSocket | JDK `java.net.http.WebSocket` | 传输零第三方依赖，库用户无依赖冲突；代价是 Listener 异步模型需自 bridging（见 §6） |
| HTTP | JDK `java.net.http.HttpClient` | 同上，够用 |
| JSON | Jackson databind | JVM 事实标准，`JsonNode` 对应 Go 的 `json.RawMessage` |
| 日志 | SLF4J api（运行时由用户决定实现） | 库不该绑定日志实现；测试用 slf4j-simple |
| 装配 | spring-boot-autoconfigure / spring-context，全部 `optional` | 不用 Spring 的用户引 jar 无任何副作用 |
| 测试 | JUnit 5 + Java-WebSocket（仅 test，做内嵌假服务端）+ Awaitility（异步断言）+ spring-boot-starter-test（装配测试） | 假服务端让传输/会话/门面测试全部离线可跑 |

## 5. 关键语义

### 5.1 配置监听与推送（与 Go 一条不差）

```mermaid
sequenceDiagram
    participant App as 业务代码
    participant CS as ConfigService
    participant S as Session
    participant T as Transport(WS)
    participant SRV as 服务端
    App->>CS: listen(ns, group, dataId, cb)
    CS->>S: subscribeConfig(digest="")
    S->>T: config.subscribe {digest}
    T->>SRV: （多路复用帧）
    Note over S: 容灾开启且快照命中：先以快照触发 FromCache 回调
    SRV-->>T: config.push {content, digest}
    T->>S: 入站队列
    S->>S: digest 相同？→ 丢弃（幂等去重）
    S-->>App: cb(ContentEvent)（分发线程上）
    S->>T: ack {seq}
```

### 5.2 断线与容灾降级

```mermaid
stateDiagram-v2
    [*] --> 在线: dial 成功
    [*] --> 降级: 首连失败且开启容灾
    在线 --> 退避重连: 断线（读空闲/网络错）
    降级 --> 退避重连: 后台持续重试
    退避重连 --> 在线: 重连成功 → 重放全部订阅
    在线 --> [*]: close
    降级 --> [*]: close（订阅仍以快照兜底）
```

退避重连期间订阅表不动，订阅不失败；重放带各自最新 digest，值未变的配置不会重复回调——这是容灾播种能“先回快照、再静默追平”的基础。

### 5.3 心跳与 404 重注册

注册成功即启动周期心跳（默认 5s）`PUT /v1/ns/beat`；收到 404 说明服务端已丢实例（重启/淘汰），自动重新 POST 注册后继续心跳。同实例重复注册先停旧心跳再注册，Close 时全部尽力注销（总预算 500ms）。

## 6. 线程模型

| 线程（命名） | 职责 | 备注 |
|---|---|---|
| `mininacos-ws-<n>` | 重连管理：退避、拨号、换地址 | 每客户端 1 条，Close 退出 |
| `mininacos-session` | 消费入站队列、digest 去重、**所有回调在此执行** | 用户回调不要做慢操作，会阻塞其他订阅的分发 |
| `mininacos-scheduler` | ping、读空闲检测、心跳 ×N、快照防抖 | 单个 ScheduledExecutorService |
| JDK WS Listener 线程 | 收帧、拼完整消息、投队列 | 只做搬运，不做业务 |

JDK WebSocket 是 Listener 异步模型（对应 Go 的 channel 需要桥接）：Listener 只负责把文本帧拼完整并投入 `BlockingQueue<Message>`（容量 256，跨重连持久），消费侧由 session 分发线程接管——语义上等价于 Go 的 `recv` 通道。写侧一把锁串行化 `sendText`（等 future 完成才许下一帧，这是 JDK 的硬约束）。

## 7. 包结构

```text
io.github.zelinw.mininacos
├── MiniNacosClient / ClientConfig        # 门面与不可变配置（Builder）
├── MiniNacosException 家族               # unchecked：NotFound / HttpStatus / TransportClosed
├── transport/   Transport · Message · Servers · WebSocketTransport
├── session/     Session · ContentEvent · Instance
│                CacheStore · Snapshot · FileCacheStore
├── api/         ConfigService · NamingService · Config · RegisterOptions
│                Picker · DefaultConfigService · DefaultNamingService · HttpApi(包内)
└── spring/      MiniNacosAutoConfiguration · MiniNacosProperties · EnableMiniNacos
```

对外只暴露根包与 `api`、`session` 的公开类型；`HttpApi` 等内部件包内可见。

## 8. Spring 装配

两个入口，覆盖 Boot 与非 Boot：

| 入口 | 用法 | 生效条件 |
|---|---|---|
| Boot 3 自动装配 | 引依赖即得 `MiniNacosClient` / `ConfigService` / `NamingService` bean | classpath 有 spring-boot；`AutoConfiguration.imports` 注册 |
| 纯 Spring | `@EnableMiniNacos`，属性走 `Environment`（`mininacos.*`） | classpath 有 spring-context |

配置项（prefix `mininacos`）：

| 属性 | 缺省 | 对应 Go Option |
|---|---|---|
| `server-addr` | 必填 | `NewClient(addr)` |
| `namespace` | public | `WithNamespace` |
| `token` | — | `WithToken` |
| `backup-servers` | — | `WithBackupServers` |
| `heartbeat-interval` | 5s | `WithHeartbeatInterval` |
| `backoff-min` / `backoff-max` | 1s / 30s | `WithBackoff` |
| `ping-interval` | 20s | —（Go 固定） |
| `request-timeout` | 5s | —（Go 固定） |
| `picker-strategy` | SMOOTH_WRR | `WithPickerStrategy` |
| `trust-ca-pem` | — | `WithTLSClient`（PEM CA 路径，自动建 SSLContext） |
| `failover-cache-dir` | — | `WithFailoverCache` |

Boot 最小配置：

```yaml
mininacos:
  server-addr: 127.0.0.1:8848
  namespace: public
```

bean 销毁时自动调用 `MiniNacosClient.close()`（心跳停、尽力注销、快照 flush），无需用户介入。

四种接入方式各有一个可运行示例（`examples/java`，`make install-java` 后按其 README 运行）：纯 Java 完整交互面、纯 Java 全局配置热更新（copy-on-write + 坏配置保留旧值，对标 Go config-holder）、Spring Boot 自动装配、纯 Spring `@EnableMiniNacos`。

## 9. 测试策略

| 层 | 手段 | 覆盖点 |
|---|---|---|
| transport | Java-WebSocket 内嵌假服务端 | 拨号/帧收发/断线重连触发 onReconnect/多地址轮换/关闭后 send 报错 |
| session | 假 Transport（队列直通） | 订阅帧形状/digest 去重/ack/重放/快照播种 FromCache |
| api | `com.sun.net.httpserver` 假 REST | Bearer 头/404→NotFound/503 轮换重试/Picker WRR 序列与冷却 |
| 门面 | 假 WS + 假 REST 端到端 | create→listen→push→close 全链路 |
| spring | `ApplicationContextRunner` | 属性绑定/bean 存在性/上下文关闭触发 close |

全部离线可跑，不依赖真实 mini-nacos 进程；`make test-java` 单命令执行。

## 10. 构建集成

- 工程位置 `sdk/java`，单模块，`mvn test` 即全量验证。
- 顶层 Makefile 增加 `test-java` 目标；Go 侧 `make test` 不受影响。
- `.gitignore` 增加 `target/`。

## 11. 与 Go SDK 的已知差异

- 错误处理从 `(err)` 换成 unchecked 异常体系；404 单独成 `NotFoundException` 供心跳判定。
- `Picker.pick()` 返回 `Optional<Instance>` 而非 `(Instance, bool)`。
- 快照文件权限 0600 在支持 POSIX 的文件系统上尽力设置，Windows 退化为普通写。
- 回调执行线程明确化为 session 分发线程（Go 为同一分发 goroutine，语义一致，这里只是把隐式约定写成文档）。
- **一处有意修正**：Go 版 `Close` 先 `stopAllHeartbeats`（清空心跳表）再 `deregisterAll`（从空表快照），导致关闭时实际不注销任何实例；Java 版 `stopAllHeartbeats` 只停任务保留表项，`deregisterAll` 快照后真正逐实例 DELETE。
