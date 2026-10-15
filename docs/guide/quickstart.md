# 快速开始

五分钟把 mini-nacos 跑起来：单机服务端 + Web 控制台 + SDK 演示。面向第一次使用的开发者。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.2 | 2026-10-16 | zelin | 控制台配置页开放写操作（新建/编辑发布/删除/回滚），更新描述 |
| v1.1 | 2026-10-16 | zelin | 新增 `go run .` 免编译直起服务端（根 main 透传 server 子命令参数） |
| v1.0 | 2026-10-15 | zelin | 初版 |

## 启动服务端

```bash
go run . --port 8848 --data-dir ./data   # 免编译直起（根 main，参数与 server 子命令一致）
# 或编译后运行（控制台已随仓库预构建并 embed）
make build
./bin/mini-nacos server --port 8848 --data-dir ./data
```

打开 <http://localhost:8848/> 即是控制台（概览 / 服务 / 配置 / 订阅 / 命名空间）。配置页支持在线新建、编辑发布、删除与历史回滚，其余页面只读。`--auth=true` 启动时首次会在日志打印一次性 bootstrap token 用于创建首个 admin。

## 试一遍核心能力

```bash
# ① 服务注册发现
curl -X POST localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8080,"weight":2}'
curl 'localhost:8848/v1/ns/instance/list?serviceName=order-svc&healthyOnly=true'

# ② 配置发布与热更新
./bin/mini-nacos config publish --server 127.0.0.1:8848 --data-id app.yaml --content 'replicas: 3'
./bin/mini-nacos config get     --server 127.0.0.1:8848 --data-id app.yaml
```

③ 用 SDK 看推送：另开终端跑演示程序（注册 + 订阅负载均衡 + 配置热更新 + 优雅下线，30 秒自动退出）：

```bash
go run ./examples/demo --addr 127.0.0.1:8848
```

期间执行 `config publish --data-id app.yaml --content 'replicas: 9'`，能看到订阅端秒级收到推送。

## 全局配置对象的最佳实践（config-holder 模式）

配置热更新的推荐姿势是「**Client 进程内单例 + atomic.Pointer 整体替换**」，仓库带了一个可运行示例：

```bash
go run ./examples/config-holder --addr 127.0.0.1:8848 [--failover ./fo-cache]
```

## 下一步

| 想做什么 | 去哪 |
|---|---|
| Go 服务正式接入 | [sdk-go 指南](sdk-go.md) |
| 用 HTTP/脚本操作 | [API 参考](../api/reference.md) |
| 部署集群 / 开 TLS / 限流 | [deployment](../ops/deployment.md) |
| 了解概念（灰度、保护阈值、持久实例…） | [concepts](concepts.md) |
| 完整验收一遍 | [TESTING](../TESTING.md) |
