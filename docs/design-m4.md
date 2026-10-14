# mini-nacos M4 技术方案：配置历史/回滚、SDK 鉴权与多地址、可观测与线性一致读

版本 v1.0（2026-10-14）。M0–M3 交付核心链路后的三个补强项：PRD P1 的配置历史+回滚、
design-m3 §10 遗留的 SDK `WithToken`（顺带多地址 failover）、以及 `/metrics` 可观测与
ReadIndex 线性一致读。不引入新的第三方依赖。

## 1. 配置历史 + 回滚

### 1.1 为什么历史放状态机而不是查 WAL

WAL 里确实保留着全部变更命令，但直接把 LogStore 当历史查询源有两个硬伤：快照压缩
（CompactBefore）之后旧命令物理删除，历史随之丢失；业务查询穿透到一致性层也破坏分层。
因此与 Nacos 的 his_config_info 表同构地，在 configsvc 状态机内建历史表——随日志复制、
随快照持久化，重启/追平自动重建。

### 1.2 数据模型

```
Service
 ├─ configs    map[key]*Config        // 现状，不变
 ├─ history    map[key][]HistoryEntry // 新：按 key 聚合，升序存储，每 key 保留最近 50 条
 └─ histVersion uint64                 // 新：全局单调版本号，仅在 Apply 内递增

HistoryEntry{Version, Type: "publish"|"delete", Content, Digest, Format, UpdatedAt}
```

确定性约束（§10 传统）：Version 由 Apply 顺序驱动、不读墙钟；UpdatedAt 一律取自
payload（Propose 侧生成，DeletePayload 为此增加 `deletedAt` 字段）。

写入规则对齐既有幂等矩阵：

```
applyPublish:  digest 相同（no-op）→ 不记历史、不推版本
               真实变化           → histVersion++，追加 publish 条目
applyDelete:   真实删除           → histVersion++，追加 delete 条目
灰度三命令:                       → 不记历史（beta 是正式版的临时覆盖，转正时才落历史）
```

### 1.3 回滚 = 一次普通发布

```
rollback(version) ──查找历史条目──► 目标 Content/Format
                     │
                     └──► Propose(CmdPublishConfig, 旧内容)   ← 不新增命令类型！
                              digest 与当前相同 → Apply 幂等 no-op（回滚到当前=成功空操作）
                              否则               → 覆盖 + 记一条新历史（回滚本身可再回滚）
```

错误语义：版本不存在 → `ErrHistoryNotFound`（404）；目标是 delete 条目 →
`ErrInvalidRollbackTarget`（400）。只有 publish 条目可作为回滚目标。

### 1.4 API 与 CLI

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/v1/cs/config/history?namespace&group&dataId` | `{count, items[]}`，新→旧 |
| POST | `/v1/cs/config/rollback` | body `{namespace, group, dataId, version}` |

CLI：`mininacos-cli config history --data-id …`、`config rollback --data-id … --version N`。
权限：history 走读（reader+），rollback 走写（operator+），复用现有角色模型。

### 1.5 快照格式 v2（向后兼容）

```json
{"configs":[…], "history":[{"key":"ns#g#d","entries":[…]}], "version":42}
```

RestoreData 按 JSON 首字节区分：`[` = M3 旧格式（只恢复 configs，历史为空、版本归零，
旧快照本就无历史可丢）；`{` = v2 完整恢复。

## 2. SDK WithToken + 多地址 failover

### 2.1 token 透传

```
WithToken(t)
 ├─ HTTP：每个请求注入 Authorization: Bearer <t>        （服务端 bearerToken 已就绪）
 └─ WS  ：拨号 URL 追加 ?token=<t>                        （服务端 /ws query 校验已就绪）
```

### 2.2 多地址轮换

transport 层新增 `Servers`（环形轮换器，primary 在前）。两处接入：

```
WS（sdk/transport/ws.go）                      HTTP（sdk/mininacos/http.go）
 supervise: dial 失败                            do(): 请求失败
   ├─ Servers.Len()>1 → Rotate()                  ├─ 可重试 = 网络错误 | 503(no leader)
   └─ 退避后打下一个地址                          ├─ 还有剩余次数 → Rotate() 重试一次
 Dial: 依次尝试全部地址后                        └─ 404 等业务错误绝不重试
 才宣告失败（启动期快速切换）
```

连接成功后粘住当前地址（与 Nacos serverlist 行为一致）。写操作可安全重试：服务端
命令全部幂等（publish digest 去重、register 覆盖、beat 续约）。

## 3. /metrics：零依赖 Prometheus 文本格式

不引入 client_golang（会拖进 protobuf 等重依赖），`internal/metrics` 手写计数器/ gauge
与 0.0.4 文本暴露格式：family 按名排序、label 按 key 排序，输出字节稳定可测。

```
                    ┌─ server.WithMiddleware 外圈计数 ─→ mini_nacos_http_requests_total{method,path,code}
请求/连接 ──────────┼─ ws.Gateway 连接与帧泵          ─→ mini_nacos_ws_connections / ws_frames_total{dir}
                    │                                   / ws_slow_consumer_drops_total
                    └─ bootstrap 5s 采集协程           ─→ mini_nacos_raft_term|commit_index|applied_index
                                                        mini_nacos_naming_instances / config_total
读路径（§4）        ────────────────────────────────→ mini_nacos_readindex_requests_total{result}
```

路由 `GET /metrics`（绕过业务鉴权，与 healthz 同级；生产部署用网络层保护是通用惯例）。

## 4. ReadIndex：线性一致读

### 4.1 问题

写请求会转发给 Leader，读不会——Follower 上的 GET 读本地已应用状态，可能读到旧数据。
M4 补 ReadIndex 协议（教学实现）：**Leader 先确认领导权仍有效，再等本地状态机追平到
确认时刻的 commitIndex，然后才读**。

```
client          Leader                          quorum
  │  GET /v1/ns/instance/list │
  │──────────────────────────►│
  │                           │ 记录 readIndex = commitIndex（t0）
  │                           │═══ 一轮心跳（空 AppendEntries）═══│
  │                           │◄── 多数派 resp.Term == 本任期 ────│ ← 领导权确认
  │                           │ WaitApplied(readIndex)：applyLoop 追平
  │◄──── 读本地状态（已含 t0 前全部提交）──────────────
```

心跳确认只需多数派响应的 Term 与本任期一致（接受任期即认可领导权；日志落后导致的
Success=false 不影响正确性——这正是 ReadIndex 与日志复制解耦的点）。

### 4.2 接口与退化路径

```go
// internal/consensus
type LinearizableReader interface {
    ReadIndex(ctx context.Context) (uint64, error) // 非 Leader 返回 ErrNoLeader
    WaitApplied(ctx context.Context, index uint64) error
}
```

raft.Node 实现完整协议；standalone 直接返回 lastIndex / 立即返回（单机同步 Apply，
天然线性一致）。server 在 forward 之内、mux 之外挂 `linearizeMiddleware`：

```
GET 且路径前缀 /v1/ns/ 或 /v1/cs/
  ├─ ReadIndex 成功 → WaitApplied(2s) → 放行，响应头 X-Mini-Nacos-Read: linearizable
  └─ 非 Leader / 确认失败 / 等待超时 → 放行本地读，响应头 X-Mini-Nacos-Read: local
```

Follower 不把读转发给 Leader（避免放大故障），诚实标注 local——客户端可感知一致性级别。
`/ws`、`/healthz`、`/metrics`、operator 状态等不参与（非业务状态读）。

## 5. 兼容性与验收

- 快照 v2 向后兼容 M3 旧格式；既有 WAL/快照可直接升级。
- 新增命令类型：无（回滚复用 PublishConfig）。
- 既有 accept-m1/2/3 行为不变；新增验收见 docs/TESTING.md M4 节（历史/回滚 CLI 全流程、
  SDK token+failover、/metrics 抓取、X-Mini-Nacos-Read 头在单机=linearizable）。
- 测试增量：configsvc 历史矩阵与快照往返、sdk token/failover、raft ReadIndex
  （Leader 确认 + Follower ErrNoLeader）、metrics 文本格式快照、server 中间件头标注。
