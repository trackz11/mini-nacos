# mini-nacos

Go 实现的简易 Nacos：服务注册中心 + 配置中心。

## 当前状态

- [x] M0/M1 工程骨架 + 服务注册发现（单机模式，WAL 持久化，TTL 心跳摘除）
- [x] M2 配置中心 + WebSocket 推送 + Go SDK（热更新、订阅、客户端负载均衡、断线重连重放）
- [x] M3 Raft 集群 + 快照持久化 + 权限认证 + 灰度发布
- [x] M4 配置历史/回滚 + SDK 鉴权与多地址 failover + `/metrics` 可观测 + ReadIndex 线性一致读
- [x] M5 命名空间管理 + 订阅关系查询 + 配置导入导出 + 只读 Web 控制台（Vite+React+TS，embed 进单二进制）
- [x] 控制台配置写操作：新建 / 编辑发布 / 删除 / 历史回滚（server 包同步按 handler 域拆分）
- [x] M6 服务级元数据（protectThreshold 防雪崩）+ 权重热调 + 持久实例/服务端 TCP·HTTP 探测
- [x] M7 TLS / 请求级 Trace / 每 IP 限流——三者均为契约化可替换（tlsconf.Source、tracing.Tracer、ratelimit.Limiter）
- [x] M8 JWT 主动吊销（jti 黑名单 + 删除用户即失效水位）+ SDK 本地容灾快照（服务端全挂时的最后已知值兜底）

## 快速开始

```bash
go run . --port 8848 --data-dir ./data    # 免编译直起（等价 bin/mini-nacos server，参数透传）
# 或
make build
./bin/mini-nacos server --port 8848 --data-dir ./data
```

### 三节点集群（M3）

```bash
mini-nacos server --node n1 --cluster "n1=127.0.0.1:18871,n2=127.0.0.1:18872,n3=127.0.0.1:18873" --data-dir ./data-n1
# n2/n3 同理（换 --node/--data-dir/--port）；写请求打到任意节点均可（Follower 自动代理到 Leader）

mini-nacos status --server 127.0.0.1:18871   # state/term/commitIndex/leader
```

### 鉴权与灰度（--auth 开启后）

```bash
# 首次启动（用户表为空）日志会打印一次性 bootstrap token；用它创建首个 admin：
mini-nacos user init --server 127.0.0.1:8848 --bootstrap-token <日志里的token> \
  --username admin --password <你的口令>
# 登录换 JWT（curl -X POST /v1/auth/login），此后 CLI 用 --token 或 MININACOS_TOKEN：

mini-nacos config beta --server 127.0.0.1:8848 --token <jwt> \
  --data-id app.yaml --content 'replicas: 9' --ips 10.1.1.1,10.1.1.2   # 灰度：白名单 IP 先收到
mini-nacos config beta-release --server 127.0.0.1:8848 --token <jwt> --data-id app.yaml  # 转正

# M8 token 吊销：本人自吊销 / admin 吊销任意；删除用户即吊销其全部存量 token
curl -X POST localhost:8848/v1/auth/token/revoke -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"token":"<目标JWT>"}'
```

### 服务注册发现（REST）

```bash
curl -X POST localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8080,"weight":1}'
curl -X PUT localhost:8848/v1/ns/beat -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8080}'   # SDK 自动每 5s 一次
curl 'localhost:8848/v1/ns/instance/list?serviceName=order-svc&healthyOnly=true'
curl -X DELETE localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8080}'
```

M6 增量——权重热调 / 服务元数据 / 持久实例：

```bash
mini-nacos service update --service order-svc --protect-threshold 0.5   # 防雪崩：健康占比过低时 healthyOnly 返回全部
mini-nacos service weight  --service order-svc --ip 10.0.0.1 --port 8080 --weight 3   # 不重注册直接改权重

# 持久实例：无需心跳，服务端按 --probe-interval 主动探测（tcp/http），仅 Leader 执行
curl -X POST localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"db-svc","ip":"10.0.0.9","port":3306,"persistent":true}'
curl -X POST localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"web-svc","ip":"10.0.0.8","port":8080,"persistent":true,"probe":"http"}'
```

### 配置中心（CLI 或 REST）

```bash
./bin/mini-nacos config publish --server 127.0.0.1:8848 --data-id app.yaml --content 'replicas: 1'
./bin/mini-nacos config get     --server 127.0.0.1:8848 --data-id app.yaml
./bin/mini-nacos config list    --server 127.0.0.1:8848
./bin/mini-nacos config history --server 127.0.0.1:8848 --data-id app.yaml   # 变更历史（新→旧）
./bin/mini-nacos config rollback --server 127.0.0.1:8848 --data-id app.yaml --version 3
./bin/mini-nacos config delete  --server 127.0.0.1:8848 --data-id app.yaml
```

推送走 WebSocket（`GET /ws`，帧信封 `{type, seq, data}`，内容指纹 SHA-256 digest），
变更即推、订阅时带 digest 差异补推、断线自动重连并重放订阅。演示：

```bash
go run ./examples/subscriber --addr 127.0.0.1:8848 --data-id app.yaml --service order-svc
```

### Go SDK

完整交互面示例（注册自动心跳 + 订阅负载均衡 + 配置热更新 + 优雅下线）：

```bash
go run ./examples/demo --addr 127.0.0.1:8848          # 默认 30s，Ctrl-C 优雅退出
```

```go
client, _ := mininacos.NewClient("127.0.0.1:8848",
    mininacos.WithToken(jwt),                        // --auth 开启时：HTTP Bearer + WS ?token=
    mininacos.WithBackupServers("127.0.0.1:8850"),   // 多地址：网络错误/503 自动切换
)
defer client.Close()

// 注册 + 自动心跳保活（Beat 404 自动重注册）；订阅 + 客户端负载均衡
_ = client.Naming().Register(ctx, "order-svc", "10.0.0.1", 8080)
picker, _ := client.Naming().Subscribe(ctx, "user-svc", func(ins []mininacos.Instance) {})
if inst, ok := picker.Pick(); ok { /* inst.IP / inst.Port，加权轮询 */ }

// 配置监听热更新（重复 Listen 同一 dataId 替换回调）
_ = client.Config().Listen("public", "DEFAULT_GROUP", "app.yaml", func(e mininacos.ContentEvent) {
    fmt.Println("updated:", e.Content)
})
```

### Java SDK（`sdk/java`，Maven 工程 `io.github.zelinw:mini-nacos-client`）

功能与 Go SDK 对齐（一条 WS 多路复用 / 断线重连重放 / 容灾快照 / TLS / 多地址），
支持 Spring Boot 自动装配与纯 Spring 注解装配。四种接入方式的可运行示例：

```bash
make install-java   # 先把 SDK 装进本地 Maven 仓库（sdk/java）

cd examples/java
mvn -q exec:java -Dexec.args="--duration 30"                                                       # ① 纯 Java：完整交互面
mvn -q exec:java -Dexec.mainClass=…examples.configholder.ConfigHolderExample -Dexec.args="--duration 30"  # ② 纯 Java：全局配置热更新（copy-on-write）
mvn -q exec:java -Dexec.mainClass=…examples.springboot.SpringBootDemoApplication -Dexec.args="--duration 30"  # ③ Spring Boot 自动装配
mvn -q exec:java -Dexec.mainClass=…examples.springplain.PlainSpringExample -Dexec.args="--duration 30"    # ④ 纯 Spring @EnableMiniNacos
```

```java
// Spring Boot：application.yml 配 mininacos.server-addr 后直接注入
@Service
class MyService(MyConfig cfg) { /* 构造器注入 ConfigService / NamingService */ }
```

## 测试与验收

```bash
make test        # 全量单测（-race，服务端 + SDK）
make accept-m1   # M1 验收：注册→TTL 摘除→幂等→重启僵尸恢复
make accept-m2   # M2 验收：配置热更新推送→服务推送→重启自动重连
make accept-m3   # M3 验收：三节点选举→Follower 转发→kill Leader 重选→追平→灰度
```

### Web 控制台

```bash
make build                      # dist 构建产物已随仓库提交，开箱即得控制台
make console && make build      # 改了前端后才需要（npm ci && npm run build 后重新 embed）
./bin/mini-nacos server --port 8848 --data-dir ./data
open http://localhost:8848/     # 概览 / 服务实例 / 配置与历史 / 订阅关系 / 命名空间
```

配置页支持**在线写操作**：新建配置、编辑发布（保存即新版本）、删除、历史版本一键回滚；
其余页面（服务/订阅/命名空间）仍为只读，写操作继续走 CLI/API。
`--auth on` 时页面自动跳登录（复用 `/v1/auth/login` 的 JWT）；开发模式进 `frontend/`
执行 `npm run dev`（Vite :5173，代理到 8848）。

### 命名空间与导入导出（M5）

```bash
./bin/mini-nacos namespace create --server 127.0.0.1:8848 --namespace prod --name 生产   # admin
./bin/mini-nacos namespace list   --server 127.0.0.1:8848                                # 含隐式 public
./bin/mini-nacos namespace delete --server 127.0.0.1:8848 --namespace prod               # 仍有数据时拒绝

./bin/mini-nacos config export --server 127.0.0.1:8848 --namespace public --file dump.json
./bin/mini-nacos config import --server 127.0.0.1:8848 --namespace public --file dump.json  # 同 digest 跳过
```

### TLS / Trace / 限流（M7，契约化可替换）

```bash
# TLS：dev 自签（证书导出到 {data-dir}/dev-cert.pem）或 file 模式；CLI 校验强制带 CA
./bin/mini-nacos server --port 8848 --data-dir ./data --tls dev --rate-limit 100
./bin/mini-nacos status --server 127.0.0.1:8848 --tls --tls-ca ./data/dev-cert.pem

# SDK：WithTLSClient(&tls.Config{RootCAs: 池})——https 注册 + wss 推送
```

每个请求自动携带 `X-Trace-Id`（入站透传/出站生成，服务端日志串联）；
限流按 remote IP 每秒计（`--rate-burst` 调突发），`/raft/*` 与 `/healthz` 豁免，
超限 429。三者的实现均为接口契约（`tlsconf.Source` / `tracing.Tracer` /
`ratelimit.Limiter`），默认零值安全：不开启时行为与之前完全一致。

## 可观测与一致性

```bash
curl -s localhost:8848/metrics | head    # Prometheus 文本格式（零依赖实现）：
                                         # http_requests_total / ws_* / raft_* / naming_instances / config_total

curl -si 'localhost:8848/v1/ns/instance/list?serviceName=order-svc' | grep X-Mini-Nacos-Read
# 单机与集群 Leader：linearizable（ReadIndex 确认后读）；Follower：local（本地最终一致读）
```

## 设计要点（一句话版）

- 写操作一律 Command → 一致性层 → WAL → 状态机应用；心跳纯内存续约，不进 WAL
- naming 与 configsvc 两个状态机由 `consensus.Router` 按命令类型共享一条 WAL
- 同内容（同 digest）重复发布是 no-op，不触发推送；配置变更事件只带 digest，推送时取内容
- 配置历史内建于状态机（随日志复制、随快照持久化），回滚 = 一次普通发布旧内容
- SDK 分层：会话层（订阅簿记/digest 去重/重连重放）只依赖 Transport 接口，M2 为 WebSocket 实现，二期可换 gRPC
- 慢消费者策略：每连接 outbound 缓冲 256，写满即断开，客户端重连 + digest 重放补齐
- Leader 业务读走 ReadIndex（心跳确认领导权 + 等应用追平），Follower 读诚实标注 local

## 文档

完整的文档体系（参考 Nacos 文档目录组织）见 **[docs/index.md](docs/index.md)**：概念模型、快速开始、Go SDK 指南、Open API 参考、部署/可观测/压测运维指南、架构说明与 FAQ。

里程碑实现规格（内部依据）：`docs/design-m1.md` ~ `design-m8.md`、`docs/PRD.md`；验收手册：[docs/TESTING.md](docs/TESTING.md)。
