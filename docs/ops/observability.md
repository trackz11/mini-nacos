# 可观测性与安全运维

metrics、trace、日志、状态自检，以及鉴权体系的日常运维（用户/token/吊销）。面向值守与排障。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.1 | 2026-10-16 | zelin | 控制台配置页支持写操作，更新图示 |
| v1.0 | 2026-10-15 | zelin | 初版 |

## 观测面总览

```mermaid
flowchart LR
    S[mini-nacos 节点] -->|GET /metrics<br/>Prometheus 文本| P[Prometheus / Grafana]
    S -->|JSON 日志（含 trace_id）| L[日志采集]
    S -->|GET /v1/operator/status| O[探活/巡检脚本]
    C[控制台 /（配置可编辑）] --> S
```

## 指标表（/metrics）

| 指标 | 类型 | 标签 | 含义 |
|---|---|---|---|
| `mini_nacos_http_requests_total` | counter | method, path, code | HTTP 请求计数（抓取自身不计） |
| `mini_nacos_ws_connections` | gauge | — | 当前 WS 连接数 |
| `mini_nacos_ws_frames_total` | counter | dir=in/out | 推送帧计数 |
| `mini_nacos_ws_slow_consumer_drops_total` | counter | — | 慢消费者断开次数（客户端消费不过来的信号） |
| `mini_nacos_readindex_requests_total` | counter | result=linearizable/local | 业务读一致性分布 |
| `mini_nacos_raft_term` / `raft_commit_index` / `raft_applied_index` | gauge | — | 集群健康三件套（仅集群模式，5s 采集） |
| `mini_nacos_naming_instances` / `config_total` | gauge | — | 业务量（5s 采集） |

**告警建议**：`raft_term` 突增（频繁选举）、`commit-applied` 差距持续拉大（应用卡顿）、慢消费者断开速率异常（某客户端卡死）、5xx 占比。

## 日志与 trace

- JSON 到 stdout；每条 HTTP 访问日志含 `trace_id`、状态码、耗时、来源 IP。
- `X-Trace-Id` 全链路透传：调用方带头 → 服务端沿用并回显响应头 → 写转发到 Leader 自动携带。排障时拿响应头里的 id 直接 grep 服务端日志。
- Follower 上的业务 GET 返回 `X-Mini-Nacos-Read: local`——读到的是本地已应用状态（最终一致），需要强一致读时打 Leader。
- 配置推送有独立事件日志 `config push`，回答"这次变更推给了谁"：

```json
{"time":"…","level":"INFO","msg":"config push","client":"order-svc","namespace":"public","group":"DEFAULT_GROUP","dataId":"app.yaml","digest":"sha256…","reason":"change"}
```

  - `client`：SDK 经 `WithClientName` 上报的服务名；未上报的连接回退为对端地址 `ip:port`。
  - `reason`：`subscribe`（订阅应答补推）/ `change`（发布变更）/ `delete`（配置删除，内容与 digest 为空）。

## 排障入口

| 现象 | 先看 |
|---|---|
| 集群无主/写 503 | 各节点 `/v1/operator/status` 的 term/leaderId 是否收敛；`--cluster` 串是否一致 |
| 推送不到客户端 | `/v1/operator/subscriptions` 确认订阅索引；慢消费者指标 |
| 实例被误摘 | 临时还是持久？临查看心跳链路；持久看探测参数与目标端口 |
| 读到旧数据 | 响应头 `X-Mini-Nacos-Read` 是否 local；改打 Leader |

## 鉴权运维

```mermaid
flowchart LR
    A[首启：日志一次性 bootstrap token] --> B[user init 建首个 admin]
    B --> C[admin 建 operator/reader<br/>并授权 namespace 列表]
    C --> D[日常：login 换 24h JWT]
    D --> E[泄露/离职：revoke 单 token<br/>或删除用户（存量全失效）]
```

| 日常操作 | 命令 |
|---|---|
| 登录 | `POST /v1/auth/login`；CLI `--token` 或 `MININACOS_TOKEN` |
| 吊销单个 token | `POST /v1/auth/token/revoke {"token":…}`（本人或 admin） |
| 禁用某用户 | 删除该用户——其全部存量 token **立即**失效（iat 水位，随 Raft 复制） |
| 重置用户表 | 清空 `{data-dir}`（含 auth-secret；换 secret 也会使全员 token 失效） |

安全边界须知：JWT 24h；权限在签发时冻结于 claims（改授权不影响存量 token，必要时删除重建用户）；TLS 强制 CA 校验无跳过开关；`/raft/*` 与 `/healthz` 不限流不鉴权（节点间信任由网络保障）。
