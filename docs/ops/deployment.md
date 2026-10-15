# 部署与配置指南

单机与集群的部署形态、全部启动参数、TLS 与数据目录管理。面向部署与运维。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.0 | 2026-10-15 | zelin | 初版 |

## 部署形态

```mermaid
flowchart LR
    subgraph 单机["单机（开发/小规模）"]
        A1[mini-nacos server] --> D1[(data/：WAL+快照+secret)]
    end
    subgraph 集群["集群（3 或 5 节点，生产）"]
        C1[节点 n1] --- C2[节点 n2]
        C2 --- C3[节点 n3]
        C1 --- C3
    end
    W[业务/SDK] -->|写自动转发 Leader| C2
    W -->|读：Leader 线性一致 / Follower 本地| C1
```

```bash
# 集群：三节点（每节点换 --node/--port/--data-dir）
M="n1=127.0.0.1:18871,n2=127.0.0.1:18872,n3=127.0.0.1:18873"
./bin/mini-nacos server --port 18871 --data-dir ./data-n1 --node n1 --cluster "$M"
```

- 节点数必须 3 或 5；`--node` 必须在成员表内；成员变更需全集群重启（动态成员未实现）。
- kill Leader 会自动重选（秒级），旧 Leader 重启后自动追平；期间写请求 503。

## 全部启动参数

优先级：flag > 环境变量 > 默认值。字符串型布尔/数值照常传值（如 `--auth=true`）。

### 基础

| flag | env | 默认 | 说明 |
|---|---|---|---|
| `--port` | MININACOS_PORT | 8848 | 监听端口 |
| `--data-dir` | MININACOS_DATA_DIR | ./data | WAL、快照、auth-secret、dev 证书所在目录 |
| `--node` | MININACOS_NODE_ID | solo | 节点 id（集群内唯一） |
| `--cluster` | MININACOS_CLUSTER | 空 | `n1=host:port,…`（3/5 个；空=单机） |
| `--log-level` | MININACOS_LOG_LEVEL | info | debug/info/warn/error（JSON 到 stdout） |
| `--wal-sync` | MININACOS_WAL_SYNC | always | `always`（每条 fsync）/ `interval`（性能优先） |
| `--wal-sync-ms` | MININACOS_WAL_SYNC_MS | 200 | interval 模式刷盘周期 |

### 租约与探测

| flag | env | 默认 | 说明 |
|---|---|---|---|
| `--lease-ttl` | MININACOS_LEASE_TTL | 15s | 临时实例无心跳判不健康 |
| `--evict-after` | MININACOS_EVICT_AFTER | 30s | 无心跳摘除（≥ lease-ttl） |
| `--check-every` | MININACOS_CHECK_EVERY | 1s | 租约巡检周期（仅 Leader） |
| `--probe-interval` | MININACOS_PROBE_INTERVAL | 5s | 持久实例探测周期（仅 Leader） |
| `--probe-timeout` | MININACOS_PROBE_TIMEOUT | 2s | 单次 TCP/HTTP 探测超时 |
| `--probe-unhealthy-after` | MININACOS_PROBE_UNHEALTHY_AFTER | 3 | 连续失败 N 次判不健康 |

### 安全

| flag | env | 默认 | 说明 |
|---|---|---|---|
| `--auth` | MININACOS_AUTH | false | JWT 鉴权（首启日志打印一次性 bootstrap token） |
| `--auth-secret` | MININACOS_AUTH_SECRET | 自动生成 | HS256 密钥；默认落 `{data-dir}/auth-secret`（0600） |
| `--tls` | MININACOS_TLS | off | `off` / `dev`（内存自签，证书导出 `{data-dir}/dev-cert.pem`）/ `file` |
| `--tls-cert` / `--tls-key` | MININACOS_TLS_CERT/KEY | — | file 模式必填 |
| `--rate-limit` | MININACOS_RATE_LIMIT | 0 | 每 IP 每秒请求数；0=关闭 |
| `--rate-burst` | MININACOS_RATE_BURST | =limit | 每 IP 令牌桶突发容量 |

## TLS 要点

- TLS 同时覆盖 REST 与 `/ws`（wss）；客户端**必须**以 CA 建立信任：CLI `--tls --tls-ca <ca.pem>`，SDK `WithTLSClient(&tls.Config{RootCAs: …})`——**不提供跳过校验的开关**（安全约束）。
- dev 自签证书 SAN 覆盖 `localhost`/回环地址，有效期 90 天；重启进程会**重新生成**（CLI/SDK 需重新加载导出的 PEM）。
- 集群间 `/raft/*` 仍是明文 HTTP（节点间信任由部署网络保障）；跨机房部署请用网络层加密。

## 数据目录与持久化

```text
{data-dir}/
├── wal/          分段 JSONL 日志（1000 条/段，冲突可截断回退）
├── snapshot/     状态机聚合快照（原子写；落后节点经 InstallSnapshot 追平）
├── auth-secret   JWT 密钥（0600；备份它=保住全部已发 token 的有效性）
└── dev-cert.pem  dev 模式导出的自签证书
```

- 重启语义：快照 → WAL 重放自愈；僵尸临时实例由 TTL 巡检在 evict-after 内自行收敛。
- 备份/恢复 = 直接拷贝整个 data-dir（先停进程）。
- 磁盘写放大主要来自 WAL；`--wal-sync interval` 可显著降低 fsync 成本，代价是宕机丢最近一个刷盘窗口的写（幂等状态机 + 客户端重试可吸收）。

## 升级兼容

- 快照格式自 M4/M5/M8 起为 v2（带历史/命名空间/吊销态），**均兼容旧格式**，可原地升级。
- 新增 flag 全部有向后兼容的默认值；旧启动脚本无需修改。
