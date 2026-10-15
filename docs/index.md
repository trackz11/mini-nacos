# mini-nacos 文档中心

这里是 mini-nacos 的完整文档入口，目录组织参考 Nacos 官方文档体系，按「理解 → 上手 → 使用 → 运维 → 深入」排列。项目进入压测与稳定性阶段后，**运维与 API 参考是日常入口**。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.1 | 2026-10-15 | zelin | 新增 Java SDK 用户文档入口（design-m9 落地） |
| v1.0 | 2026-10-15 | zelin | 初版：M0–M8 功能收口后的全量文档落地 |

## 目录

| 分类 | 文档 | 对应 Nacos 文档 | 读它做什么 |
|---|---|---|---|
| 导览 | [concepts](guide/concepts.md) | 什么是 Nacos / 概念 | 理解领域模型：Namespace、Service、实例、配置、灰度、订阅 |
| 导览 | [quickstart](guide/quickstart.md) | 快速开始 | 5 分钟跑起单机 + 控制台 + SDK 演示 |
| 用户 | [sdk-go](guide/sdk-go.md) | SDK 文档 | Go SDK 全能力使用指南与最佳实践 |
| 用户 | [sdk-java](../sdk/java/README.md) | SDK 文档 | Java SDK 使用指南（含 Spring Boot / 纯 Spring 装配） |
| 用户 | [api/reference](api/reference.md) | Open API / OpenAPI | REST 全端点 + WebSocket 帧协议 + 错误码 |
| 运维 | [deployment](ops/deployment.md) | 集群部署 / 参数 | 单机/集群部署、全部启动参数、TLS、数据目录 |
| 运维 | [observability](ops/observability.md) | 监控指标 / 权限认证 | metrics 指标表、trace、日志；鉴权与 token 吊销 |
| 运维 | [performance](ops/performance.md) | 压测与容量 | 压测场景设计、观测点、已知边界（下一阶段主战场） |
| 开发 | [architecture](dev/architecture.md) | 架构/开发者指南 | 模块图、Raft、命令路由、确定性守则、契约缝清单 |
| 通用 | [faq](faq.md) | FAQ | 常见问题速查 |
| 通用 | [TESTING](TESTING.md) | — | 按序执行的验收手册（单测→脚本→手动） |

另有按里程碑演进的设计规格（实现依据，偏内部）：`design-m1.md` ~ `design-m8.md`、`design-m9-java-sdk.md`、`PRD.md`。

## 阅读路径建议

```mermaid
flowchart LR
    A[新接手] --> B[concepts 概念]
    B --> C[quickstart 跑起来]
    C --> D{用什么接入}
    D -->|Go 服务| E[sdk-go 指南]
    D -->|Java 服务| E2[sdk-java 指南]
    D -->|HTTP/脚本| F[api/reference]
    E & F --> G[deployment 部署]
    G --> H[observability 监控告警]
    H --> I[performance 压测找瓶颈]
    I --> J[architecture 深入内核]
```

功能开发已收口（M0–M8），当前阶段的主线是**压测与缺陷收敛**——遇到行为异常先查 [faq](faq.md) 与 [TESTING](TESTING.md) 的预期输出，再对照 [architecture](dev/architecture.md) 定位模块。
