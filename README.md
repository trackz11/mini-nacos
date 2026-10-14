# mini-nacos

Go 实现的简易 Nacos：服务注册中心 + 配置中心。

## 当前状态

- [x] M0/M1 工程骨架 + 服务注册发现（单机模式，WAL 持久化，TTL 心跳摘除）
- [x] M2 配置中心 + WebSocket 推送 + Go SDK（热更新、订阅、客户端负载均衡、断线重连重放）
- [ ] M3 Raft 集群 + 权限认证 + 灰度发布

## 快速开始

```bash
make build
./bin/mini-nacos server --port 8848 --data-dir ./data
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

### 配置中心（CLI 或 REST）

```bash
./bin/mini-nacos config publish --server 127.0.0.1:8848 --data-id app.yaml --content 'replicas: 1'
./bin/mini-nacos config get     --server 127.0.0.1:8848 --data-id app.yaml
./bin/mini-nacos config list    --server 127.0.0.1:8848
./bin/mini-nacos config delete  --server 127.0.0.1:8848 --data-id app.yaml
```

推送走 WebSocket（`GET /ws`，帧信封 `{type, seq, data}`，内容指纹 SHA-256 digest），
变更即推、订阅时带 digest 差异补推、断线自动重连并重放订阅。演示：

```bash
go run ./examples/subscriber --addr 127.0.0.1:8848 --data-id app.yaml --service order-svc
```

### Go SDK

```go
client, _ := mininacos.NewClient("127.0.0.1:8848")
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

## 测试与验收

```bash
make test        # 全量单测（-race，服务端 + SDK）
make accept-m1   # M1 验收：注册→TTL 摘除→幂等→重启僵尸恢复
make accept-m2   # M2 验收：配置热更新推送→服务推送→重启自动重连
```

## 设计要点（一句话版）

- 写操作一律 Command → 一致性层 → WAL → 状态机应用；心跳纯内存续约，不进 WAL
- naming 与 configsvc 两个状态机由 `consensus.Router` 按命令类型共享一条 WAL
- 同内容（同 digest）重复发布是 no-op，不触发推送；配置变更事件只带 digest，推送时取内容
- SDK 分层：会话层（订阅簿记/digest 去重/重连重放）只依赖 Transport 接口，M2 为 WebSocket 实现，二期可换 gRPC
- 慢消费者策略：每连接 outbound 缓冲 256，写满即断开，客户端重连 + digest 重放补齐

## 文档

- [docs/PRD.md](docs/PRD.md) — 产品需求（第一期范围、里程碑与验收）
- [docs/design-m1.md](docs/design-m1.md) — M0/M1 实现规格
- [docs/design-m2.md](docs/design-m2.md) — M2 实现规格（帧协议、SDK 分层、存储可替换性）
