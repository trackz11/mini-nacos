# mini-nacos M5 技术方案：命名空间管理、订阅查询与配置导入导出、只读控制台

版本 v1.0（2026-10-15）。M4 交付后按优先级补齐的三个运维向功能：命名空间从隐式字符串
升级为可管理资源；暴露 WS 网关已有的订阅索引；新增 Vite + React + TS 只读控制台并保持
单二进制交付。不引入新的 Go 运行时依赖（前端依赖仅构建期）。

## 1. 命名空间管理 API

### 1.1 现状与目标

namespace 目前是隐式字符串：配置/实例/用户角色都引用它，但没有创建、删除、列举接口。
M5 新增第四个状态机 `internal/nssvc`，与 naming/configsvc/authsvc 共享同一条 WAL
（Router 按命令类型分发，design-m2 §4.2 模式不变）。

```
Command(CmdCreateNamespace / CmdDeleteNamespace)
        │
        ▼
   ┌────────┐  Router  ┌────────┬────────────┬─────────┬────────┐
   │  WAL   │ ───────► │ naming  │ configsvc  │ authsvc │ nssvc  │  ← M5 新增
   └────────┘          └────────┴────────────┴─────────┴────────┘
```

### 1.2 数据模型与命令

```go
type Namespace struct {
    ID          string    // 即各 API 里的 namespace 参数
    Name        string    // 展示名（如 "生产环境"）
    Description string
    CreatedAt   time.Time // Propose 侧生成，Apply 不读时钟（§10 惯例）
}
```

- `CreateNamespace`：upsert 语义——ID 已存在则更新 Name/Description（幂等矩阵与
  configsvc 同风格：真实变化才产生效果）。
- `DeleteNamespace`：ID 不存在 → no-op。
- **public 为隐式命名空间**：不可删除、Exists 恒真、list 结果中带 `implicit:true` 标注。

### 1.3 API 与权限

| 方法 | 路径 | 角色 | 说明 |
|---|---|---|---|
| POST | `/v1/namespace` | admin | body `{namespace, name?, description?}` |
| DELETE | `/v1/namespace?namespace=x` | admin | 见删除守卫 |
| GET | `/v1/namespace/list` | reader+ | `{count, items[]}`（含隐式 public） |

**删除守卫**（API 层判定，非 Apply 内——避免跨状态机读）：仍有配置、实例或用户引用
该 namespace 时拒绝（400）；public 拒绝（400）。CLI 新增 `namespace create/delete/list`。

## 2. 订阅关系查询 + 配置导入导出

### 2.1 订阅查询

ws 网关本来就维护两级订阅索引（configsvc.Key → 连接、ns#svc → 连接），只差暴露：

```
GET /v1/operator/subscriptions（reader+）
→ {"configCount":N,"serviceCount":M,
   "configs":[{"namespace","group","dataId","clients":[{"id","remoteIP"}]}],
   "services":[{"namespace","serviceName","clients":[…]}]}
```

`Gateway.SubscriptionsSnapshot()` 在 g.mu 下浅拷贝索引；server 经 `Options.Subscriptions`
接口注入（bootstrap 传网关），保持 server 不反向依赖 ws 包。

### 2.2 导入导出（单命名空间）

```
GET  /v1/cs/config/export?namespace=x        → JSON 文件流（attachment）
     {"exportedAt","namespace","items":[{group,dataId,content,format,digest}]}
POST /v1/cs/config/import                    → 逐条 upsert（走 Publish → Raft）
     body {"namespace":"x","items":[{group,dataId,content,format}]}
     → {"imported":N,"skipped":M}  （skipped = 同 digest no-op）
```

- **强制单 namespace**：导出必填 `?namespace=`，导入 body 固定 namespace——与鉴权
  中间件的 namespace 粒度（query/body 探测）严格对齐，不留越权面。
- 上限：单条 content ≤ 256KB（沿用现有校验）、单次 ≤ 1000 条。
- CLI：`config export --namespace x --file dump.json`、`config import --namespace x --file dump.json`。

## 3. 只读控制台（frontend/，Vite + React + TS）

### 3.1 形态与交付

```
frontend/                     ← Vite + React 18 + TS 5，无重型 UI 库（手写轻量样式）
  src/  …页面与组件
  dist/                       ← 构建产物；embed 占位 index.html 提交，其余 gitignore
  embed.go                    ← package frontend；//go:embed all:dist → Dist() fs.FS
```

- 生产：`make console`（npm ci && npm run build）→ `go:embed` 进二进制，server 挂在 `/`。
  无 node 环境时 `make build` 仍可用（embed 到占位页，提示"运行 make console"）。
- 开发：`npm run dev`（Vite :5173，`/v1`、`/metrics`、`/healthz` proxy 到 8848）。

### 3.2 页面（全部只读）

| 路由 | 内容 | 数据源 |
|---|---|---|
| `/` 概览 | 节点状态（state/term/commitIndex）、实例数、配置数、订阅数、登录态 | status + 列表 totals + subscriptions |
| `/services` | 命名空间选择 + 服务分页表 → 行点击下钻实例表（健康徽标/权重/metadata） | service/list → instance/list |
| `/configs` | 命名空间选择 + 配置分页表 → 详情抽屉（内容 + 历史版本列表） | config/list → config + history |
| `/subscriptions` | 配置订阅 / 服务订阅两张表（含客户端 IP） | operator/subscriptions |
| `/namespaces` | 命名空间列表（implicit 徽标） | namespace/list |
| `/login` | 用户名/密码 → `/v1/auth/login` → token 存 localStorage | — |

鉴权：fetch 封装统一带 `Authorization: Bearer`；任意请求 401 → 跳 `/login`；
`--auth off` 时无 401 自然免登录。静态资源（`/`、`/assets/*`）豁免业务鉴权——
页面本身不含数据，数据全部经既有鉴权 API 获取。

### 3.3 安全约束落实

- 控制台不发起任何服务端外发请求（同源 fetch），无 SSRR 面；
- 登录表单不预置任何可用凭据字面量（空输入 + placeholder）；
- token 仅存 localStorage，登出即清除。

## 4. 兼容性与验收

- 新增命令类型 CreateNamespace/DeleteNamespace；既有命令与快照不受影响，M4 及以前的
  数据可直接升级（nssvc 空 = 只有隐式 public，行为与现状一致）。
- 验收：`go test ./... -race`（16 包，新增 nssvc）；accept-m1/2/3 不变；
  TESTING.md v1.2 新增 §9（namespace/订阅/导入导出/控制台）。
