# 更新日志（Changelog）

本文件记录 mini-nacos 的全部显著变更。按版本（里程碑）一行一条，**版本 / 时间 / 摘要 / 主要事项**四列，新版本在最上。

**维护约定**：每次功能新增 / 行为变更 / 缺陷修复，在提交前于「未发布」行的「主要事项」列对应类型分组下追加编号条目，一句话说清做了什么；里程碑收口时把「未发布」行改为正式版本号并补齐时间与摘要。

| 版本 | 时间 | 摘要 | 主要事项 |
|---|---|---|---|
| 未发布 | 2026-10-16 | SDK 傻瓜门面落地；配置读取接入推送缓存；连接身份与推送可观测；服务端与控制台工程化整理 | 【新增】<br>1. Go SDK 包级傻瓜门面 `Init/Get/GetConfig/Group/LoadAndListen/Services`（design-m9 §13，同坐标只拉一次+监听、之后纯内存、推送原子替换），`examples/facade-demo` 演示<br>2. Java SDK 傻瓜门面：`MiniNacos` 单例、`ConfigHolder<T>`、内容级 `get/ConfigGroup/ServiceDirectory` + Spring 双装配，README 重写为介绍型并新增 QUICKSTART（design-m9 §12）<br>3. SDK 连接身份 `WithClientName`：WS 拨号带 `?client=`，服务端推送日志/订阅快照按它标识连接，未上报回退 `ip:port`<br>4. 服务端配置推送事件日志 `config push`（client/namespace/group/dataId/digest/reason），回答"这次变更推给了谁"<br>5. Go SDK 日志统一带 `file:line` 源码前缀，IDE 控制台可点击跳转<br>6. 控制台配置页开放写操作（新建/编辑发布/删除/回滚 + 确认对话框），其余页面保持只读<br>7. 根目录 `main.go` 支持 `go run .` 直起服务端；`internal/server/server.go` 按 handler 域拆为九文件（纯搬移）<br>【变更】<br>1. `Config().Get` 读取语义：监听中的 dataId 直接返回推送维护的本地缓存（首个 Get 一次 HTTP 播种，之后零 HTTP），未监听保持单次拉取、退订即失效——修复"每次读都打服务端、推送白做"<br>2. facade 包级单例改 `atomic.Pointer` 无锁读（原互斥锁在热路径把全部配置读串行化），`facadeMu` 只守护 Init/Close<br>【修复】<br>1. Go SDK `Close` 注销顺序缺陷：`stopAllHeartbeats` 先清表致 `deregisterAll` 空转，优雅退出时实例未被注销 |
| M9 | 2026-10-16 | Java SDK 首个完整版本（`sdk/java`，io.github.zelinw:mini-nacos-client，Java 17；892c619） | 【新增】<br>1. 对标 Go SDK 全集：多路复用 WS 传输（退避重连/ping 读空闲/多地址轮换/TLS）、Session digest 去重回放容灾播种、Config Get·Listen、Naming 注册心跳（Beat 404 自动重注册）、Picker 平滑 WRR/随机/失败冷却、容灾快照<br>2. Spring 装配双入口：Boot3 自动装配（`mininacos.*` 属性）+ 纯 Spring `@EnableMiniNacos`<br>3. `examples/java`：纯 Java 完整交互面 / 全局配置热更新 / Spring Boot / 纯 Spring 四种接入示例 |
| 文档体系 | 2026-10-15 | 参照 Nacos 文档体系落地全量项目文档（M0–M8 收口版；b9bf122） | 【新增】<br>1. PRD + 各里程碑设计文档 + `docs/guide`（上手/SDK 指南）+ `docs/dev`（架构/测试）+ `docs/ops`（可观测性/安全运维）分层文档 |
| M8 | 2026-10-15 | JWT 主动吊销 + SDK 本地容灾快照（1a3a73d） | 【新增】<br>1. JWT 主动吊销：token 带 jti+iatn，jti 黑名单（`/v1/auth/token/revoke`）+ 用户删除水位（只前进不回退），随 Raft 复制、进快照<br>2. SDK `WithFailoverCache(dir)`：推送落盘最后已知值（0600/原子写/防抖），服务端全挂时降级启动（FromCache 回调），重连后自动追平 |
| M7 | 2026-10-15 | TLS / 请求级 Trace / 每 IP 限流，契约化可替换实现（a861bf6） | 【新增】<br>1. TLS：`--tls off\|dev\|file`（dev 自签 ECDSA 导出 dev-cert.pem），SDK `WithTLSClient`<br>2. X-Trace-Id 入站清洗透传/生成，日志附 trace_id<br>3. 每 IP 令牌桶限流（Noop/全局/每 IP 可替换），`/raft/*`、`/healthz` 豁免 |
| M6 | 2026-10-15 | 服务级元数据 / 权重热调 / 持久实例 + 服务端探测（2d634ee） | 【新增】<br>1. `ServiceInfo`：protectThreshold 防雪崩 + Metadata<br>2. 实例权重热调（推送即时反映到订阅端 WRR）<br>3. 持久实例（免租约/驱逐免疫）+ 服务端健康探测（TCP/HTTP，leader-only，翻转经 Raft） |
| M5 | 2026-10-15 | 命名空间管理 / 订阅查询 / 导入导出 / 只读 Web 控制台（067704a、81a515f、afedc66） | 【新增】<br>1. 命名空间管理 API：nssvc 状态机（public 隐式不可建删，删除守卫）<br>2. `GET /v1/operator/subscriptions` 订阅索引；配置导出/导入（同 digest 跳过）<br>3. 只读 Web 控制台（Vite+React+TS，go:embed 单二进制）+ 深色重设计 |
| M4 | 2026-10-15 | 配置历史回滚 / SDK 鉴权多地址 / metrics / ReadIndex（3a41f04） | 【新增】<br>1. 配置历史与回滚（状态机内建历史，回滚=重新发布旧内容）+ CLI<br>2. SDK `WithToken`（HTTP Bearer + WS ?token=）、`WithBackupServers` 环形轮换<br>3. 零依赖 `/metrics`（Prometheus 文本格式）；ReadIndex 线性一致读（Follower 诚实降级，`X-Mini-Nacos-Read` 响应头） |
| M3 | 2026-10-14 | Raft 集群 / 快照持久化 / JWT 认证 / 灰度发布（9dfe794） | 【新增】<br>1. Raft：选举/复制/快照/WAL（单一 Raft 替代 Distro+JRaft，固定 3 节点；心跳不进 Raft）<br>2. JWT 认证与用户管理（admin/operator/readonly 三角色）<br>3. 配置灰度发布：IP 白名单 beta，白名单内推 beta、名单外推正式版 |
| M2 | 2026-10-14 | 配置中心 / WebSocket 推送网关 / Go SDK 第一版（8bd085f） | 【新增】<br>1. 配置中心：发布/查询/删除/分页列表，SHA-256 内容指纹<br>2. /ws 统一推送网关：订阅即比对快照、变更推送、慢消费者断开兜底<br>3. Go SDK：Client / Config Get·Listen（digest 去重、断线补齐）/ Naming 注册心跳 / Picker 加权轮询 |
| M1 | 2026-10-14 | 工程骨架与服务注册发现（ef7ab4c） | 【新增】<br>1. cobra 入口、/healthz、WAL 存储<br>2. 实例注册/心跳保活（15s 不健康/30s 摘除）、实例列表、健康位、lease 巡检驱逐 |
| 示例与工具 | 2026-10-14/15 | 接入示例与仓库整理（92e9127、5f06223、ad58ab9、24fb41d） | 【新增】<br>1. `examples/demo` SDK 完整交互面演示<br>2. `examples/config-holder` 全局配置热更新最佳实践<br>3. `examples/subscriber` 订阅器（后补 --namespace/--group/--name）<br>【修复】<br>1. gitignore 点开头目录模式笔误，清理误跟踪的 .mimosa |
