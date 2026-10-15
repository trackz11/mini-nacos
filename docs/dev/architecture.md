# 架构说明

模块划分、一致性内核与扩展缝。给要读代码、修 bug 或做增强的人。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.1 | 2026-10-16 | zelin | 控制台配置写操作（新建/编辑/删除/回滚）；internal/server 按 handler 域拆分为多文件 |
| v1.0 | 2026-10-15 | zelin | 初版 |

## 模块总览

```mermaid
flowchart TB
    subgraph 入口["入口层"]
        CLI[cobra CLI<br/>config/service/user/namespace/status]
        CONSOLE[控制台（配置可编辑，其余只读）<br/>frontend/ React+TS，embed 进二进制]
    end
    subgraph 服务层["internal/server：中间件链（自外向内）"]
        TR[trace] --> RL[限流] --> MT[metrics] --> RC[recover+log] --> AU[auth] --> FW[写转发] --> LI[线性一致读] --> MX[路由 mux]
    end
    subgraph 一致性层["internal/consensus + raft + standalone"]
        RT[Router：按命令类型分发] --> RAFT[raft.Node<br/>选举/复制/快照/ReadIndex]
        RT --> SA[standalone：单机直通]
    end
    subgraph 状态机["四状态机共享一条日志"]
        NM[naming 注册发现+租约+探测] --> ST[(storage：分段 WAL + 快照)]
        CS[configsvc 配置+灰度+历史] --> ST
        AS[authsvc 用户+JWT+吊销] --> ST
        NS[nssvc 命名空间] --> ST
    end
    WS[ws 网关：订阅索引+推送扇出] --> NM & CS
```

一切内存变更的唯一路径是 `Command → Propose → WAL → Router.Apply → 状态机`。心跳是唯一例外（纯内存租约，不进日志）。

## 一致性内核（raft）

- 教学级但守正确性红线：随机选举超时防平票、**投票前先持久化 term/votedFor**、日志新旧比较、只直接提交当前 term（Leader 上任先写 Noop 解锁旧条目）、更高 term 立即让位。
- 快照 = 三/四状态机的聚合导出 + 日志压缩；落后节点走 InstallSnapshot 追平。
- 领导权切换回调驱动**单主副作用**：lease 巡检与持久实例探测仅 Leader 开启；新 Leader 先接管宽限（全部租约重置）再开巡检，避免全量误摘。
- ReadIndex：Leader 记录 commitIndex → 一轮心跳确认领导权 → 等应用追平 → 本地读即线性一致；Follower 诚实降级 local。

## 确定性守则（改状态机必读）

| 守则 | 违反的后果 |
|---|---|
| Apply 内绝不读墙钟/随机数 | 重放与复制结果发散 → 集群状态分叉 |
| 时间戳/序号一律由 payload 携带（Propose 侧生成） | 同上 |
| 命令幂等（digest 相同 no-op、不存在 no-op） | 崩溃重放重复应用出脏状态 |
| 快照按 key 排序导出 | 字节不稳定，快照比对/测试脆裂 |

## 契约缝清单（可替换扩展点）

| 契约 | 位置 | 内置实现 | 换实现想象空间 |
|---|---|---|---|
| `Consensus` / `LinearizableReader` | internal/consensus | raft / standalone | 更成熟的共识库 |
| `Transport` | sdk/transport | WebSocket | gRPC（PRD 二期预留） |
| `tlsconf.Source` | internal/tlsconf | dev 自签 / 文件证书 | ACME、K8s Secret 轮换 |
| `tracing.Tracer` | internal/tracing | X-Trace-Id + 随机 hex | OpenTelemetry bridge |
| `ratelimit.Limiter` | internal/ratelimit | Noop / 全局桶 / 每 IP 桶 | 分布式限流 |
| `CacheStore` | sdk/session | 文件快照 | 加密存储 |
| `Authenticator`（design-m8 §3 设计） | 规划中 | 本地用户表+JWT | OIDC / LDAP 登录中心 |

新增横切能力优先做成契约 + 默认实现 + bootstrap 装配点，业务代码零改动——这是本项目的既定模式。

## 包结构速查

| 目录 | 职责 | 测试覆盖要点 |
|---|---|---|
| internal/storage | 分段 WAL、快照、meta | 半行截断恢复、中部损坏拒启 |
| internal/raft | 一致性内核 | 选举/冲突回退/换主追平/ReadIndex |
| internal/naming | 注册发现状态机、租约、探测器 | 幂等矩阵、TTL 时序、防雪崩、探测翻转 |
| internal/configsvc | 配置/灰度/历史 | digest 幂等、回滚、快照 v2 |
| internal/authsvc / nssvc | 用户/JWT/吊销、命名空间 | 权限矩阵、水位、删除守卫 |
| internal/server | 路由与中间件链 | 校验表、鉴权 401/403、转发、429、trace |
| internal/ws | 推送网关 | 差异推送、慢消费者、订阅快照 |
| internal/{metrics,tracing,ratelimit,tlsconf} | 三个横切契约 + 指标 | 各自数学与格式 |
| sdk/{transport,session,mininacos} | SDK 三层 | 重连重放、digest 去重、failover、TLS |

各里程碑的实现级细节见 `design-m1.md` ~ `design-m8.md`（含取舍记录与已知简化），验收口径见 `TESTING.md`。
