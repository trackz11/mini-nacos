# mini-nacos

Go 实现的简易 Nacos：服务注册中心 + 配置中心。

## 当前状态

- [x] M0/M1 工程骨架 + 服务注册发现（单机模式，WAL 持久化，TTL 心跳摘除）
- [ ] M2 配置中心 + WebSocket 推送 + Go SDK
- [ ] M3 Raft 集群 + 权限认证 + 灰度发布

## 快速开始

```bash
make build
./bin/mini-nacos server --port 8848 --data-dir ./data
```

REST API（JSON）：

```bash
# 注册实例（重复注册幂等，按更新处理）
curl -X POST localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8080,"weight":1}'

# 心跳续约（SDK 建议 5s 一次；15s 无心跳判不健康，30s 摘除，均可配）
curl -X PUT localhost:8848/v1/ns/beat -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8080}'

# 实例列表 / 仅健康实例 / 服务列表
curl 'localhost:8848/v1/ns/instance/list?serviceName=order-svc'
curl 'localhost:8848/v1/ns/instance/list?serviceName=order-svc&healthyOnly=true'
curl 'localhost:8848/v1/ns/service/list'

# 注销
curl -X DELETE localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
  -d '{"serviceName":"order-svc","ip":"10.0.0.1","port":8080}'
```

## 测试与验收

```bash
make test        # 全量单测（-race）
make accept-m1   # M1 验收脚本：注册→TTL 摘除→幂等→重启僵尸恢复
```

## 设计要点（一句话版）

- 写操作一律 Command → 一致性层 → WAL → 状态机应用；心跳纯内存续约，不进 WAL
- 临时实例重启后由 WAL 重放 + TTL 巡检在 EvictAfter 内自愈（僵尸语义）
- 单机模式与集群共用 `Consensus` 接口，M3 替换为 Raft 时业务代码零改动

## 文档

- [docs/PRD.md](docs/PRD.md) — 产品需求（第一期范围、里程碑与验收）
- [docs/design-m1.md](docs/design-m1.md) — M0/M1 实现规格（接口签名、WAL 语义、任务拆解）
