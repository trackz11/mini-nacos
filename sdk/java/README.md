# mini-nacos-client

mini-nacos 的 Java 客户端 SDK：**一条 WebSocket 承载全部长链路**——配置订阅、服务订阅、心跳全部多路复用，断线自动退避重连并按 digest 差异补推订阅。功能与 Go SDK 一一对应，服务端零改动；额外提供 Spring Boot / 纯 Spring 装配与三层递进的 API 深度。

> 接入教程见同目录 [QUICKSTART.md](QUICKSTART.md)；设计规格见 [design-m9](../../docs/design-m9-java-sdk.md)。

## 数据模型（先懂这个再用）

mini-nacos 的数据分两级域，**命名空间是第一级**（环境/租户隔离，不同命名空间完全隔离，默认 `public`）：

```mermaid
flowchart TB
    NS["Namespace 命名空间（public / dev / prod …）"]
    NS --> G["Group 分组（默认 DEFAULT_GROUP）"]
    G --> D["DataID 一条配置（app.yaml）<br/>内容 + digest + 格式 + 历史版本"]
    NS --> SVC["ServiceName 服务（order-service）<br/>服务无 group，两级坐标"]
    SVC --> I["Instance 实例 × N<br/>ip:port + 权重 + 健康位 + 元数据"]
```

| 域 | 完整坐标 | 回答的问题 |
|---|---|---|
| 配置（Config） | `namespace → group → dataId` | 这条配置当前内容是什么？变了推给我 |
| 服务（Naming） | `namespace → serviceName → 实例` | 这个服务名下有哪些健康实例？变了推给我 |

一条配置的完整坐标如 `public#DEFAULT_GROUP#app.yaml`；配置域 API 里 namespace/group 传空自动补默认值。命名空间是 **client 级隔离**：一个 client 绑定一个默认命名空间（可按坐标跨命名空间读配置），跨命名空间的服务发现请为每个命名空间各建一个 client。

## 核心特性

- **配置中心**：单次拉取、监听热更新（digest 幂等去重，值不变不回调）、历史回滚由服务端保障；
- **服务发现**：注册 + 自动心跳（Beat 404 自动重注册）、订阅全量实例推送、客户端负载均衡（平滑加权轮询 / 加权随机、失败 10s 冷却）；
- **可靠性**：断线指数退避重连（多地址轮换）、本地容灾快照（服务端全挂时进程重启也能降级启动、订阅以最后已知值兜底）、TLS（wss/https）；
- **三层 API 深度**：按需选择傻瓜程度，随时升降级（见下）；
- **轻依赖**：运行时仅 Jackson + SLF4J；Spring 相关依赖全部 optional。

## 架构

```mermaid
flowchart LR
    APP[业务应用] --> CLIENT
    subgraph MAVEN["io.github.zelinw:mini-nacos-client"]
        CLIENT["门面 MiniNacosClient<br/>create / close 生命周期"]
        NS["NamingService<br/>注册 · 心跳 · 订阅"]
        CS["ConfigService<br/>Get · Listen"]
        PICK["Picker<br/>平滑WRR / 加权随机 / 失败冷却"]
        HTTP["HttpApi<br/>REST + 多地址容错"]
        SESS["Session 会话层<br/>订阅表 · digest去重 · 重放 · 容灾播种"]
        FC["FileCacheStore<br/>容灾快照（防抖落盘）"]
        TRP["WebSocketTransport<br/>重连 · 退避 · ping/空闲"]
        SPRING["Spring 装配<br/>Boot 自动装配 · @EnableMiniNacos"]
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

## 三层 API 总览

| 层 | 入口 | 适合 |
|---|---|---|
| 傻瓜门面 | `MiniNacos.get / group().get / services().pick` | 要"直接拿值"，不想管监听与缓存 |
| 托管热更新 | `MiniNacos.loadAndListen → ConfigHolder<T>` | 强类型配置对象 + 自己持有句柄 |
| 进阶全能力 | `MiniNacosClient.create → config()/naming()` | 注册实例、自定义回调、精细控制 |

三层共用同一个底层 client（傻瓜门面内部就是进阶 API 的组合）；用法示例统一在 [QUICKSTART.md](QUICKSTART.md)。

## 构建与测试

```bash
mvn test                # 61 个用例，全部离线（内置假 WS/REST 服务端）
# 仓库根目录：make test-java / make install-java（装进本地 Maven 仓库）
```

## 与 Go SDK 的差异

异常体系（404 → `NotFoundException`）、`Optional<Instance> pick()`、一处**有意修正**：Go 版 `Close` 曾先清心跳表再注销导致注销空转，Java 版真正逐实例注销（Go 侧同源缺陷已于 2026-10-16 修复）。完整清单见 design-m9 §11。
