# design-m9：Java SDK（mini-nacos-client）

把 Go SDK 的客户端能力全集带到 JVM：一个独立 Maven 工程（`sdk/java`），只依赖公开 HTTP/WS 协议，功能与 Go SDK 一一对应，并新增 Spring / Spring Boot 装配支持。**服务端零改动。**

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.4 | 2026-10-16 | zelin | §13 Go SDK 镜像门面（Init/Get/Group/LoadAndListen/Holder/Services，语义与 §12 一致） |
| v1.3 | 2026-10-16 | zelin | §12 扩充：内容级 get / ConfigGroup 分组门面 / ServiceDirectory 服务目录（傻瓜式二层） |
| v1.2 | 2026-10-16 | zelin | 新增 §12 高级门面：MiniNacos 单例 + loadAndListen + ConfigHolder（傻瓜式层） |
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
- **一处有意修正**：Go 版 `Close` 先 `stopAllHeartbeats`（清空心跳表）再 `deregisterAll`（从空表快照），导致关闭时实际不注销任何实例；Java 版 `stopAllHeartbeats` 只停任务保留表项，`deregisterAll` 快照后真正逐实例 DELETE。（Go 侧同源缺陷已于 2026-10-16 同步修复，外部工程接入验证确认注销生效。）

## 12. 高级门面：傻瓜式接入层（MiniNacos + ConfigHolder）

进阶 API（ClientConfig/MiniNacosClient/Session）保持不动；在其上叠加一个静态门面，
屏蔽"创建 client / listen 回调 / 线程语义 / 生命周期"全部细节，业务代码一行拿到热更新句柄。

### 12.1 形状

```java
// 启动时一次（幂等规则：重复 init 抛 IllegalStateException；close 后可再次 init）
MiniNacos.init(ClientConfig.builder().serverAddr("127.0.0.1:8848").build());
// init 时自动注册 JVM shutdown hook 调 close（停心跳/尽力注销/flush 快照）

ConfigHolder<AppConfig> holder = MiniNacos.loadAndListen("app.yaml", AppConfig.class);
AppConfig cfg = holder.get();          // 任何时刻读最新值；首次成功加载前为 null
AppConfig cfg2 = holder.getOrDefault(fallback);
MiniNacos.client();                    // 逃生舱：返回底层 MiniNacosClient 走进阶 API
MiniNacos.close();                     // 幂等
```

重载族（与 ConfigService 的空参补默认规则一致）：

| 方法 | 语义 |
|---|---|
| `loadAndListen(dataId, Class<T>)` | JSON 反序列化（Json.MAPPER） |
| `loadAndListen(ns, group, dataId, Class<T>)` | 同上，显式三元组 |
| `loadAndListen(dataId, Function<String,T> decoder)` | 自定义解码（yaml/properties 由用户解析，SDK 不加依赖） |
| `loadAndListen(dataId, Class<T>, Consumer<T> onChange)` | 每次成功替换后回调（分发线程上，勿阻塞） |

### 12.2 ConfigHolder 语义（对应 Go 的指针更新）

Go 靠指针换指向；Java 的等价物是**不可变对象 + 持有者间接层**：

- holder 引用终身不变（= Go 指针的稳定地址）；
- 内部 `AtomicReference<T>` 整体替换（= 换指向），T 必须按不可变设计（record / 全 final 字段）；
- 推送/初始加载到达 → 解码成功 → 原子替换；**解码失败保留旧值并记 warn**（坏配置不清空线上配置）；
- 读侧 `get()` 无锁，拿到的永远是完整一致的快照。

### 12.3 loadAndListen 的取值顺序

1. 先 `get()` HTTP 拉当前值（拉不到**不抛**：配置未发布/服务端暂不可达是常态，记 warn）；拉到且解码成功 → holder 置初值；
2. 再挂 listen：容灾快照播种（FromCache）与服务端差异推送都会走同一条"解码→替换"路径；
3. 仅 listen 发送失败（未开容灾且未连接）原样抛出。

### 12.4 线程与生命周期

- 解码与替换全部发生在 session 分发线程；onChange 回调同线程；
- init 幂等性用 AtomicBoolean 守护；close 与 MiniNacosClient.close 同一编排；
- Spring 场景仍建议直接用 Boot 自动装配（§8），本门面服务于纯 Java 应用。

### 12.5 内容级傻瓜 get 与分组门面（v1.3）

比 ConfigHolder 更进一步：调用方连 holder 都不用持有，按坐标直接取内容；
SDK 内部维护 `(namespace, group, dataId) → ConfigHolder<String>` 注册表
（ConcurrentHashMap.computeIfAbsent，首次访问时 load + listen，之后全走内存）。

```java
String content = MiniNacos.get("app.yaml");                    // 默认 ns + DEFAULT_GROUP
String content = MiniNacos.get("prod", "PAY", "rate.yaml");     // 完整三元组

ConfigGroup pay = MiniNacos.group("prod", "PAY");               // 分组门面（用户点名的"多设计一个类"）
String rate = pay.get("rate.yaml");                             // 等价上一行；同注册表，无额外状态
ConfigHolder<String> h = pay.holder("rate.yaml");               // 需要感知初值/null 时拿底层 holder
```

语义：

- **首次** get：同步 HTTP load 一次（失败不抛，返回 null——等推送/快照兜底）并挂监听；之后 get 永远 O(1) 内存读，推送到达自动原子替换（String 整体替换，无解码环节，天然不可变）；
- 首次成功加载前 get 返回 null（与服务端"配置尚未发布"的空值语义一致），需要默认值用 `pay.holder(id).getOrDefault(...)`；
- 重复 get 同一坐标幂等复用；close 后 get 抛 IllegalStateException（先 init）。

### 12.6 ServiceDirectory 服务目录（v1.3，与 12.5 对称的 Naming 傻瓜层）

按服务名直接拿"当前实例列表 / 挑一个实例"，SDK 内部订阅一次并持续维护，
实例增删、健康翻转、权重热调自动反映到后续调用：

```java
ServiceDirectory ns = MiniNacos.services();            // namespace 取 init 时 ClientConfig 的配置

List<Instance> list = ns.instances("user-service");   // 缓存快照；首批推送前为空列表
Optional<Instance> one = ns.pick("user-service");     // 按配置的策略（默认平滑 WRR）挑一个健康实例
```

实现为纯组合：内部 `Map<serviceName, Picker>`，首次访问经
`client.naming().subscribe(serviceName, null)` 建订阅拿 Picker（DefaultNamingService
已在推送回调里整体 replace），instances 即 `Picker.instances()`，pick 即 `Picker.pick()`
（健康过滤 + 失败冷却语义全部继承）。不新增任何订阅机制。

**不做 `services(namespace)` 重载**：底层 `naming().subscribe` 与 Go SDK 一致，
订阅固定走 client 配置的 namespace（命名空间是 client 级隔离）；跨命名空间
服务发现 = 每个 namespace 各 init 一个 client。12.5 的配置坐标在 holderOf 入口
统一归一化（空 namespace → init 配置值、空 group → DEFAULT_GROUP），
保证 `get("id")` 与 `get("public","DEFAULT_GROUP","id")` 命中同一缓存条目。

## 13. Go SDK 镜像门面（v1.4）

`sdk/mininacos` 提供与 §12 语义一致的傻瓜层（同一套设计，Go 惯用形），用法文档在
docs/guide/sdk-go.md「快速接入」。API 映射：

| 能力 | Java（§12） | Go |
|---|---|---|
| 单例初始化 | `MiniNacos.init(cfg)` | `mininacos.Init(addr, opts...) error` |
| 释放 | `MiniNacos.close()` | `mininacos.Close()`（幂等；close 后可再 Init） |
| 逃生舱 | `MiniNacos.client()` | `mininacos.FacadeClient() *Client` |
| 内容级取值 | `get(dataId)` / `get(ns,group,dataId)` | `Get(dataID)` / `GetConfig(ns, group, dataID)` |
| 分组门面 | `group(ns,group).get(id)` | `Group(ns, group).Get(id)` |
| 托管热更新 | `loadAndListen(id, decoder)` | `LoadAndListen(dataID, decode func(string)(T,error)) (*Holder[T], error)` |
| 持有者 | `ConfigHolder<T>.get/getOrDefault` | `Holder[T].Get()/GetOrDefault(def)`（atomic.Pointer 整体替换） |
| 服务目录 | `services().instances/pick` | `Services().Instances(svc)` / `Pick(svc)`（ns 跟随 Init 配置） |

语义不变量：内容级注册表（坐标归一化后 computeIfAbsent / sync.Map 等价物，首次
访问 load+listen、之后纯内存、推送原子替换）；未发布时 Go 返回零值空串（与 Java 的
null 对应，空串歧义用 Holder 消歧）；decode 失败保留旧值；`Services()` 不做显式
namespace 重载（跨命名空间 = 多 client）；`Picker` 补导出 `Instances()` 快照方法。
