# 概念与领域模型

mini-nacos 的核心概念与 Nacos 一一对应（命名与语义对齐），本文解释每个概念是什么、之间什么关系。给第一次接触本项目或 Nacos 的读者。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.0 | 2026-10-15 | zelin | 初版 |

## 领域模型总览

```mermaid
flowchart TB
    NS["Namespace 命名空间（环境隔离单元）"] --> GRP["Group 分组（默认 DEFAULT_GROUP）"]
    GRP --> CFG["DataID 配置项（一条可热更新的内容）"]
    NS --> SVC["Service 服务（一组提供相同功能的实例）"]
    SVC --> INS["Instance 实例（ip:port + 权重 + 健康态）"]
    CFG -. 订阅 .-> APP["业务应用"]
    SVC -. 订阅 .-> APP
```

三级寻址 `Namespace → (Group) → DataID/Service` 是一切 API 的坐标。`Group` 只作用于配置中心；服务发现里 Namespace 直接下到 Service。

## Namespace：环境隔离

- 隐式存在 `public`（不可创建/删除），其它命名空间由 admin 创建（M5），**删除有守卫**：仍有配置、实例或被用户授权引用时拒绝。
- 权限粒度到 namespace：operator/reader 只能操作授权范围内的命名空间，admin 全局。

## Service 与 Instance：服务发现

一个 Service 是实例表 + 服务级元数据的集合：

| 属性 | 说明 |
|---|---|
| 实例 (ip:port) | 权重（WRR 分流）、健康态、metadata（≤16 项） |
| protectThreshold | 保护阈值：健康占比低于它时，`healthyOnly` 查询**返回全部实例**——宁可把流量分给不健康实例，也不返回空列表引发上游雪崩 |
| 服务 metadata | 展示/路由用键值对 |

### 实例的两种生存模式

```mermaid
stateDiagram-v2
    state "临时实例（默认）" as tmp {
        [*] --> 健康: 注册
        健康 --> 不健康: 15s 无心跳
        不健康 --> 摘除: 30s 无心跳
        健康 --> 摘除: 30s 无心跳
        不健康 --> 健康: 心跳恢复
    }
    state "持久实例 persistent" as per {
        [*] --> 健康: 注册（无需心跳）
        健康 --> 不健康: 服务端探测连续失败×3
        不健康 --> 健康: 探测一次成功
    }
    摘除 --> [*]: 仅主动注销（持久实例）
```

- **临时实例**：客户端心跳保活（SDK 自动 5s 一次），无心跳按 TTL 摘除——适合弹性伸缩的常驻服务。
- **持久实例**：服务端主动探测（TCP 或 HTTP），注册后长存、仅主动注销——适合数据库、第三方端点这类"不会发心跳"的目标。探测仅在 Raft Leader 上执行，翻转经一致性层复制。

## 配置中心：发布、灰度与历史

```mermaid
flowchart LR
    subgraph 配置生命周期
        A[发布 v1] --> B[发布 v2<br/>SHA-256 digest 变化即推送]
        B --> C{灰度?}
        C -->|是| D[beta 版：仅白名单 IP 收到]
        D --> E[转正：全员收到 / 放弃：白名单退回正式版]
        C -->|否| F[正式版]
        F --> G[回滚：把历史版本内容重新发布]
    end
    B -. 每次真实变更记录历史（含删除，每 key 留 50 条） .-> H[(历史表)]
```

三个关键语义：

- **digest 去重**：内容指纹（SHA-256）相同就是没变——不写日志、不推送、不记历史。重复发布是安全的。
- **推送带全量内容**：订阅方拿到的始终是完整新值，SDK 侧再做 digest 去重决定是否回调业务。
- **灰度按连接 IP 判定**：白名单内连到 beta 内容，名单外仍是正式版。

## 订阅与推送

客户端通过一条 WebSocket 长连接订阅配置与服务；断线自动重连并重放订阅（digest 差异补推）。服务端对慢消费者（256 帧缓冲写满）直接断开，靠客户端重连重放收敛——推送永远不给发布路径添堵。

## 一致性与集群

3/5 节点 Raft：**写**只发生在 Leader（Follower 自动转发），**读**默认本地最终一致、Leader 上走 ReadIndex 线性一致（响应头 `X-Mini-Nacos-Read: linearizable|local` 可感知）。心跳不进共识层（纯内存租约），健康翻转才走 Raft。
