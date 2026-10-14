# mini-nacos M7 技术方案：TLS / Trace / 限流（契约化可替换）

版本 v1.0（2026-10-15）。三件安全/可运维能力全部以「契约接口 + 默认实现 + bootstrap
装配点」交付（与 consensus.Consensus、sdk Transport 同款接缝风格）：实现可整体替换，
不动业务代码。不引入新第三方依赖（令牌桶手写、自签证书 stdlib）。

## 0. 契约总览

```
internal/tlsconf.Source      TLSConfig() → 换证书来源（dev 自签 / 文件 / 未来 ACME·K8s）
internal/tracing.Tracer      Header()/NewID() → 换 trace 方案（默认 X-Trace-Id，未来 OTel bridge）
internal/ratelimit.Limiter   Allow(key) → 换限流策略（Noop / 全局桶 / 每 IP 桶，未来分布式）
```

三个契约都有零值安全的默认形态：TLS off、Tracer 恒有、Limiter Noop——**默认行为与
M6 完全一致**，accept-m1/2/3 不受影响。

## 1. TLS

```go
// internal/tlsconf
type Source interface { TLSConfig() (*tls.Config, error) }
func DevSelfSigned() Source   // 启动时内存生成 ECDSA P-256/SHA256 自签（SAN: localhost/127.0.0.1/::1），缓存
func FromFiles(cert, key string) Source  // 生产证书文件
```

- 配置：`--tls off|dev|file`（env MININACOS_TLS），file 模式必填 `--tls-cert/--tls-key`。
- 装配：bootstrap 在 Run 里从 Source 取 `*tls.Config` 挂到 `http.Server.TLSConfig`
  （MinVersion 1.2），有配置则 `ListenAndServeTLS("","")`——REST 与 /ws（wss）同时生效。
- SDK：`WithTLSClient(cfg *tls.Config)`——HTTP 基址切 https、WS 拨号切 wss 并带
  TLSClientConfig；`InsecureTLSConfig()` 便捷构造（dev 自签用）。
- CLI：root 持久 flag `--tls`（走 https）+ `--tls-ca <ca.pem>`（信任的 CA；缺省即跳过
  校验，匹配 dev 自签）。env：MININACOS_TLS / MININACOS_CA。

## 2. Trace id

```go
// internal/tracing
type Tracer interface {
    Header() string // 携带与回写的头名
    NewID() string  // 新 id 生成器
}
func Default() Tracer // "X-Trace-Id" + crypto/rand 16 字节 hex（32 字符）
```

- 中间件（最外层）：入站头有合法 id（≤64 字节、可打印）则沿用，否则生成；
  写回响应头 + 注入 context；`WithMiddleware` 的请求日志附带 trace_id 字段。
- 转发链路自动透传（forward 中间件整包 Clone header）。
- 换实现 = 换 Tracer（如对接 W3C traceparent / OpenTelemetry）。

## 3. 接口限流

```go
// internal/ratelimit
type Limiter interface { Allow(key string) bool }
func Noop() Limiter                       // 恒放行（默认）
func Global(rps float64, burst int) Limiter // 全局令牌桶（手写：mutex + 时间补偿补充）
func PerIP(rps float64, burst int) Limiter  // 每 key（remote IP）桶 + lastSeen 惰性 GC
```

- 配置：`--rate-limit N`（每 IP 每秒 N 次，0=关闭）+ `--rate-burst B`（默认 = N），
  env MININACOS_RATE_LIMIT / MININACOS_RATE_BURST。
- 中间件：超限返回 429 + `Retry-After: 1`（JSON errorResponse）。
- **豁免**：`/raft/*`（节点间 RPC 绝不能被限流拖垮集群）与 `/healthz`（探活）。
- 测试用可注入时钟驱动令牌桶数学（补充速率、burst 上限、key 隔离）。

## 4. 中间件链（更新后）

```
trace（最外：定 id、回写头、注入 ctx）
 └ recover+log（日志带 trace_id）
    └ requestMetrics
       └ auth → forward → linearize → mux
ratelimit 插在 auth 之前、trace/log 之后（限流命中的请求也有日志与 trace id）
```

## 5. 验收

- 三包单测（契约语义 + 令牌桶数学 + 自签证书加载）；
- server 中间件测试（trace 回显/生成、429+豁免）；
- SDK TLS 测试（httptest TLS + wss 拨号）；
- 真机：`--tls dev --rate-limit 5` 启动 → `curl -k https://...` 正常、第 6 个请求 429、
  响应头带 X-Trace-Id、日志含 trace_id；CLI `--tls` 可用。
- 默认关闭时行为与 M6 逐字节一致（accept-m1/2/3 回归）。
