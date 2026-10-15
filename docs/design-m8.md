# mini-nacos M8 技术方案：SDK 本地容灾快照 + JWT 主动吊销

版本 v1.0（2026-10-15）。两个生产刚需收尾：服务端全挂/重启时的客户端兜底；token
泄露与用户禁用后的即时失效。最后给出认证外部化（登录中心）的契约化演进方向（仅设计）。

## 1. SDK 本地容灾快照（failover cache）

### 1.1 问题

服务端全部不可用时：已建立的客户端**内存里**还有最后的服务列表与配置内容（订阅态），
但**进程重启后**没有任何兜底——`NewClient` 拨号失败直接报错。Nacos 客户端以本地
failover 文件解决此问题，我们对齐。

### 1.2 形态

```
WithFailoverCache(dir)          // Option，显式开启；dir 为快照目录（用户给）
  │
  ├─ 启动：加载 {dir}/mininacos-failover.json（0600，原子写：tmp+rename）
  │    ├─ 配置内容/服务列表 → 播种 session 缓存
  │    │    （Listen/Subscribe 立即以缓存内容触发一次回调——应用拿到"最后已知值"）
  │    └─ 服务端不可达时 NewClient 不再报错：返回降级态客户端（transport 后台退避重连）
  │
  └─ 运行：每次推送更新内存缓存并落盘（0600 原子写）
```

### 1.3 数据与行为细节

- 快照 JSON：`{savedAt, configs:[{ns,group,dataId,digest,content}], services:[{ns,svc,instances:[…]}]}`。
- **内容缓存是 opt-in 的**：不开 failover 时 session 仍只存 digest（现状，省内存）；
  开启后配置订阅额外留全量内容。
- 回调标记：`ContentEvent` / 服务回调增加来源标注（`snapshot: true` 或事件字段
  `FromCache bool`），应用可区分"在线推送"与"容灾兜底"。
- Picker：订阅即播种——服务端全挂时 `Pick()` 仍按最后已知实例列表（含健康位）返回。
- 一致性边界：快照是**最终一致的最后已知值**，服务端恢复后重连重放自动追平
  （digest 差异补推机制复用）；不做参数声明式的"强制 failover 模式"（Nacos 的
  failover-server 文件开关不在本期）。
- 安全：文件 0600；目录由调用方指定；内容可能敏感，文档明示。

### 1.4 测试

- session 播种/落盘/往返单测（fake transport 推送 → 文件 → 新 session 加载回放回调）。
- 集成：真 server 订阅+发布 → kill server → 新 NewClient(WithFailoverCache) 成功、
  Listen/Subscribe 拿到缓存值；server 重启后自动重连并推新值。

## 2. JWT 主动吊销

### 2.1 现状与缺口

JWT（HS256、24h）claims 已含 `sub/role/nss/iat/exp`，**无 jti**；签发后权限冻结在
claims 里，服务端无任何失效手段——token 泄露只能等过期或换 secret（全员失效）。

### 2.2 两级吊销（都进 Raft，authsvc 状态机扩展）

```
① 单 token 黑名单（token 泄露场景）
   Login 签发时增加 jti（crypto/rand 16 字节 hex）
   Revoke(jti, exp, sub)：revoked[jti] = exp（exp 到期后惰性清理，无界增长免疫）
   Authenticate：验签通过后查 jti ∈ revoked → ErrTokenRevoked

② 用户级水位（用户被删/禁用场景）
   applyDelete(username) 顺带 revokedAt[username] = cmd 时间戳（payload 携带，确定性，只前进取 max）
   Authenticate：token 的签发时刻 < revokedAt[sub] → ErrTokenRevoked
   （水位永不回退：删除→重建同名用户不会让旧账号的已失效 token 复活；
    比较用纳秒精度 iatn claim，避免秒内删除漏杀）
```

- **幂等矩阵**：Revoke 已存在的 jti → no-op；水位回拨不可能（payload 时间戳）。
- **快照 v2**：`{users:[…], revoked:[{jti,exp,sub}], revokedAt:{user:ts}}`；
  兼容旧 `[]User` 数组格式（首字节 `[`，吊销态清零）。
- `Authenticate` 保持读锁快速路径（黑名单 map 查询）。

### 2.3 API 与权限

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/v1/auth/token/revoke` | body `{token}`；**本人可吊销自己的**，admin 可吊销任何人的 |

- 实现：服务端先 `Authenticate(token)` 解出 jti/sub/exp（不要求仍有效——泄露的
  token 可能已被改密，但签名可验），再 Propose 吊销命令。
- 删除用户即吊销其全部存量 token（② 自动生效）。
- 新增 `CmdRevokeToken`（payload `{Jti, Sub, Exp, RevokedAt}`）。

### 2.4 测试

- 签发→吊销→Authenticate 拒绝（ErrTokenRevoked）；过期项惰性清理；
- 删除用户 → 其 token 立即失效；重建用户后新 token 可用、旧 token 仍拒（iat 水位）；
- 自吊销/admin 吊销/越权 403；快照 v2 往返 + 旧格式兼容；幂等重放。

## 3. 认证外部化演进方向（仅设计，本期不实现）

生产形态应把**认证**交给登录中心（OIDC/LDAP/SSO），mini-nacos 只做**授权**：

```go
// 契约缝：Authenticate 的可替换实现集合
type Authenticator interface { Authenticate(token string) (Identity, error) }
```

- 现有「本地用户表 + HS256 JWT」降级为默认实现（Authenticator 之一）；
- OIDC 实现：以 issuer JWKS 验 bearer token，claims 映射 role×namespaces
  （角色映射表可做成小配置）；CLI/SDK/WS 的 token 传递协议完全不变；
- 登录中心负责密码/多因素/会话治理，用户表退化为"角色与 namespace 的本地授权映射"
  （甚至可全部来自 token claims）。接入时业务代码零改动——与 TLSSource/Limiter
  的契约化方式一致。
