# API 参考（REST + WebSocket）

对齐 Nacos Open API 风格的完整接口参考。所有请求/响应均为 JSON；鉴权开启时除豁免端点外需带 `Authorization: Bearer <JWT>`（WS 用 `?token=`）。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.0 | 2026-10-15 | zelin | 初版（M0–M8 全量端点） |

## 通用约定

| 约定 | 说明 |
|---|---|
| 缺省值 | namespace 缺省 `public`；group 缺省 `DEFAULT_GROUP`；weight 缺省 1.0 |
| 一致性 | 写打到任意节点会自动转发 Leader；GET 业务读在 Leader 上线性一致（`X-Mini-Nacos-Read: linearizable`），Follower 为本地读（`local`） |
| 限流 | 开启后超限返回 `429 + Retry-After: 1`；`/raft/*`、`/healthz` 豁免 |
| 链路 | 每个响应带 `X-Trace-Id`（入站同名头合法则透传，否则生成） |
| 集群无主 | 写请求返回 `503 no leader yet` |

## 服务发现

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/ns/instance` | 注册。body：`{namespace, serviceName, ip, port, weight, metadata, persistent, probe}`；`persistent:true` 为持久实例（`probe`: tcp\|http） |
| DELETE | `/v1/ns/instance` | 注销（body 同上，key 字段即可） |
| PUT | `/v1/ns/beat` | 心跳。临时实例续约；持久实例 no-op；未知实例 404（SDK 的重注册信号） |
| GET | `/v1/ns/instance/list` | 参数 `namespace, serviceName, healthyOnly`。健康占比低于 protectThreshold 时 healthyOnly 也返回全部（防雪崩） |
| PUT | `/v1/ns/instance/weight` | 权重热调。body：`{namespace, serviceName, ip, port, weight}`（不重注册，推送即时生效） |
| GET | `/v1/ns/service/list` | 服务名分页：`namespace, page, pageSize(≤500)` |
| GET | `/v1/ns/service` | 服务信息：protectThreshold、metadata、实例计数（count/healthy/persistent） |
| PUT | `/v1/ns/service` | 更新服务信息。body：`{namespace, serviceName, protectThreshold?, metadata?}`（缺省字段保留现值） |

## 配置中心

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/cs/config` | 发布。body：`{namespace, group, dataId, content(≤256KB), format(text\|yaml\|json\|properties)}`；同 digest 幂等 no-op |
| GET | `/v1/cs/config` | 查询（返回内容 + digest + 灰度元信息） |
| DELETE | `/v1/cs/config` | 删除（推送空内容告知订阅方） |
| GET | `/v1/cs/config/list` | 配置分页（namespace, page, pageSize） |
| GET | `/v1/cs/config/history` | 变更历史，新→旧（含 delete 条目） |
| POST | `/v1/cs/config/rollback` | 回滚 = 重新发布历史版本。body：`{namespace, group, dataId, version}` |
| GET | `/v1/cs/config/export` | 导出单命名空间全部配置（attachment JSON） |
| POST | `/v1/cs/config/import` | 导入。body：`{namespace, items:[{group, dataId, content, format}]}`（≤1000 条；同 digest 跳过） |
| POST | `/v1/cs/config/beta` | 灰度。body：`{namespace, group, dataId, content, ips:[白名单]}` |
| POST | `/v1/cs/config/beta/release` | 灰度转正（query：namespace/group/dataId） |
| POST | `/v1/cs/config/beta/abandon` | 放弃灰度，白名单退回正式版 |

## 命名空间 / 认证 / 系统

| 方法 | 路径 | 角色 | 说明 |
|---|---|---|---|
| POST / DELETE / GET | `/v1/namespace`、`/v1/namespace/list` | 建删 admin；列表 reader+ | 删除守卫：仍被配置/实例/用户引用时 400；`public` 不可建删 |
| POST | `/v1/auth/login` | 豁免 | `{username, password}` → `{token, expiresAt}`（24h） |
| POST | `/v1/auth/token/revoke` | 本人或 admin | `{token}`：单 token 吊销；删除用户即吊销其全部存量 token |
| POST / DELETE / GET | `/v1/auth/user`、`/v1/auth/user/list` | admin | 用户管理；首 admin 用 `X-Bootstrap-Token`（启动日志一次性打印） |
| GET | `/v1/operator/status` | reader+ | 节点状态（nodeId/state/leaderId/term/commitIndex…） |
| GET | `/v1/operator/subscriptions` | reader+ | 订阅关系（每配置/服务的客户端 IP 列表） |
| GET | `/healthz`、`/metrics`、`/` | 豁免 | 探活、Prometheus 文本、控制台 |

角色权限矩阵：admin 全通过；operator 读写（限授权 namespace，用户管理除外）；reader 只读（限授权 namespace）。

## WebSocket 帧协议（`GET /ws`）

信封 `{type, seq, data}`，一条连接同时承载配置与服务订阅：

```mermaid
sequenceDiagram
    participant C as 客户端
    participant S as 服务端
    C->>S: config.subscribe {namespace, group, dataId, digest?}
    S-->>C: subscribe.ok 或 config.push（digest 不同/未带时全量补推）
    Note over S: 发布/灰度/删除/回滚 → 按连接 IP 推应得版本
    S-->>C: config.push {…, content, digest}
    C->>S: ack {seq}
```

| 帧类型 | 方向 | 说明 |
|---|---|---|
| `config.subscribe` / `config.unsubscribe` | ↑ | 订阅时带本地 digest，服务端据此差异补推 |
| `config.push` | ↓ | 全量内容 + digest；删除推空内容 |
| `service.subscribe` / `service.unsubscribe` | ↑ | 服务订阅 |
| `service.push` | ↓ | 全量实例列表（含健康位/权重，排序稳定） |
| `subscribe.ok` / `ack` / `error` | ↓ | 确认与错误 |

慢消费者（256 帧缓冲写满）会被服务端断开，客户端重连 + digest 重放自动补齐。

## 错误码速查

| 码 | 场景 |
|---|---|
| 400 | 参数校验失败 / 回滚目标非法 / 命名空间删除守卫 / token 已过期 |
| 401 | 缺 token / 无效 / 已吊销（`token revoked`） |
| 403 | 角色或 namespace 越权 / 越权吊销他人 token |
| 404 | 资源不存在（实例/配置/服务/用户/命名空间/历史版本） |
| 429 | 触发限流 |
| 503 | 集群选举中无 Leader / 转发失败 |
