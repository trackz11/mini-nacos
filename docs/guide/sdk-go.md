# Go SDK 用户指南

`sdk/mininacos` 的全能力使用指南。SDK 只依赖公开 HTTP/WS 协议（不 import 服务端 internal），外部工程经 `replace` 指向本仓库即可使用。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.0 | 2026-10-15 | zelin | 初版 |

## 分层与连接管理

```mermaid
flowchart LR
    subgraph Client["Client（进程内一个实例即可）"]
        N[Naming：注册+自动心跳<br/>订阅+Picker 负载均衡]
        C[Config：Get / Listen 热更新]
    end
    N & C --> S[Session：订阅簿记 / digest 去重 / 重连重放 / 容灾快照]
    S --> T[Transport 抽象<br/>（WebSocket 实现，可替换）]
    T -->|断线| T2[退避重连 1s→30s<br/>多地址轮换]
```

**一个进程一个 Client**：它背后是一条 WS 连接 + 心跳协程 + 重连循环，在 `main` 创建、`defer Close()`（Close 会尽力注销全部已注册实例）。断线后 Session 自动重放全部订阅，配置按 digest 差异补推，不丢事件。

## 引入方式

```bash
# 独立工程 go.mod：
require github.com/zelinw/mini-nacos v0.0.0
replace github.com/zelinw/mini-nacos => /path/to/mini-nacos
```

```go
import "github.com/zelinw/mini-nacos/sdk/mininacos"
```

## 服务注册发现

```go
client, _ := mininacos.NewClient("127.0.0.1:8848")
defer client.Close()
ctx := context.Background()

// 注册 + 自动心跳（Beat 404 会自动重注册）
_ = client.Naming().Register(ctx, "order-svc", "10.0.0.1", 8080,
    mininacos.WithWeight(2), mininacos.WithMetadata(map[string]string{"zone": "a"}))

// 订阅 + 客户端负载均衡：默认平滑加权轮询，可换加权随机
picker, _ := client.Naming().Subscribe(ctx, "user-svc", func(ins []mininacos.Instance) {})
if inst, ok := picker.Pick(); ok { /* inst.IP / inst.Port */ }
```

订阅推送携带**全量实例列表**（含健康位与权重）；实例摘除、权重热调、健康翻转都会触发推送，Picker 立即生效。实例故障可用 `picker.ReportFailure(ip, port)` 摘除本地可用性。

## 配置监听与热更新

```go
_ = client.Config().Listen("public", "DEFAULT_GROUP", "app.yaml", func(e mininacos.ContentEvent) {
    // 只在内容真实变化（digest 不同）时回调；e.FromCache=true 表示容灾快照来源
    fmt.Println("new content:", e.Content)
})
```

推荐的全局配置对象模式见 [quickstart](quickstart.md) 的 config-holder 示例：`atomic.Pointer[AppConfig]` 整体替换、解析失败保留旧值。

## 可靠性选项

| Option | 作用 | 何时用 |
|---|---|---|
| `WithToken(jwt)` | HTTP 加 `Authorization: Bearer`，WS 拨号加 `?token=` | 服务端 `--auth=true` |
| `WithBackupServers(addr…)` | 网络错误/503 时换机重试一次（写操作幂等，安全） | 多节点集群 |
| `WithFailoverCache(dir)` | 推送落盘最后已知值；服务端全挂时**进程重启也能降级启动**（缓存值 + `FromCache` 回调） | 生产必备 |
| `WithTLSClient(cfg)` | https + wss；必须配 `RootCAs`（服务端 `--tls dev` 导出 `dev-cert.pem`） | TLS 部署 |
| `WithHeartbeatInterval` / `WithBackoff` / `WithPickerStrategy` | 心跳周期 / 重连退避区间 / 负载均衡策略 | 按需调优 |

### 容灾快照的行为边界

快照是**最终一致的最后已知值**：服务端恢复并重连后自动追平；文件按敏感数据处理（0600、原子写），目录由调用方指定。

## 与服务端语义的对齐点

- 重复注册 = 更新（幂等）；同实例重复 Register 会先停旧心跳循环。
- `Close()` 主动注销全部实例（总时限 500ms，尽力而为）——滚动发布时先注销再退出，避免摘除延迟。
- 临时实例 15s/30s TTL 是服务端默认（可调），心跳周期默认 5s，留了充足余量。
