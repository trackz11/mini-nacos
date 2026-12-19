# Go SDK 用户指南

`sdk/mininacos` 的接入指南：站在**你自己工程的视角**——怎么引依赖、main 里几行代码跑通监听与注册、推送来了怎么安全地更新全局配置。SDK 只依赖公开 HTTP/WS 协议（不 import 服务端 internal）。

| 版本 | 时间 | 修改人 | 修改简介 |
|---|---|---|---|
| v1.5 | 2026-10-16 | zelin | `Config().Get` 监听中改读本地缓存（推送维护，零 HTTP）；新增 `WithClientName` 连接身份；SDK 日志带 `file:line` 前缀 |
| v1.4 | 2026-10-16 | zelin | 新增「快速接入：傻瓜门面」章节（Init/Get/Group/LoadAndListen/Services，与 Java SDK 对称） |
| v1.3 | 2026-10-16 | zelin | 开头补数据模型小节（namespace → group/dataId 与 service 两级坐标） |
| v1.2 | 2026-10-16 | zelin | 重写为外部工程视角：完整可抄的引入步骤与最小程序、全局配置热更新模式 |
| v1.1 | 2026-10-16 | zelin | 补 ReportFailure 签名勘误 |
| v1.0 | 2026-10-15 | zelin | 初版 |

## 数据模型（先懂这个再用）

mini-nacos 的数据分两级域，**命名空间是第一级**（环境/租户隔离，默认 `public`）：

```mermaid
flowchart TB
    NS["Namespace 命名空间（public / dev / prod …）"]
    NS --> G["Group 分组（默认 DEFAULT_GROUP）"]
    G --> D["DataID 一条配置（app.yaml）<br/>内容 + digest + 历史版本"]
    NS --> SVC["ServiceName 服务（order-svc）<br/>服务无 group，两级坐标"]
    SVC --> I["Instance 实例 × N<br/>ip:port + 权重 + 健康位 + 元数据"]
```

| 域 | 完整坐标 | API 里传空时的缺省 |
|---|---|---|
| 配置（Config） | `namespace → group → dataId` | namespace 取 client 配置、group 取 `DEFAULT_GROUP` |
| 服务（Naming） | `namespace → serviceName → 实例` | namespace 固定取 client 配置（无 group 这一级） |

命名空间是 **client 级隔离**：一个 client 绑定一个命名空间，跨命名空间请各建 client。

## 分层与连接管理

```mermaid
flowchart LR
    subgraph Client["Client（你的进程里一个实例）"]
        N[Naming：注册+自动心跳<br/>订阅+Picker 负载均衡]
        C[Config：Get / Listen 热更新]
    end
    N & C --> S[Session：订阅簿记 / digest 去重 / 重连重放 / 容灾快照]
    S --> T[Transport 抽象<br/>（WebSocket 实现，可替换）]
    T -->|断线| T2[退避重连 1s→30s<br/>多地址轮换]
```

**一个进程一个 Client**：它背后是一条 WS 连接 + 心跳协程 + 重连循环，在 `main` 创建、`defer Close()`（Close 会尽力注销全部已注册实例）。断线后 Session 自动重放全部订阅，配置按 digest 差异补推，不丢事件。

## 第一步：把 SDK 引进你的工程

SDK 尚未发到公共 module 代理，用 `replace` 指向本仓库的本地克隆（团队共用时推到 git 仓库打 tag，之后去掉 replace 直接 `require github.com/trackz11/mini-nacos <tag>` 即可）：

```bash
mkdir myapp && cd myapp
go mod init example.com/myapp
```

go.mod 里加两行：

```text
require github.com/trackz11/mini-nacos v0.0.0
replace github.com/trackz11/mini-nacos => /path/to/mini-nacos   # 你的本地克隆路径
```

拉依赖：

```bash
go mod tidy
```

## 快速接入：傻瓜门面（推荐先看）

不想管连接、监听、缓存替换的话，用包级门面（语义与 Java SDK 的 `MiniNacos.*` 一致，设计见 design-m9 §12/§13）：

```go
// main 启动时一次（重复 Init 报错；Close 幂等，进程退出自动不需要——想显式释放就 defer mininacos.Close()）
// WithClientName 传你自己的服务名：服务端推送日志/订阅快照按它标识这条连接，不传回退 ip:port
if err := mininacos.Init("127.0.0.1:8848", mininacos.WithClientName("order-svc")); err != nil { panic(err) }

// 配置：按坐标直接拿内容。首次访问自动「拉一次 + 挂监听」，之后永远走内存，
// 服务端发布/修改后下一次 Get 就是新值；未发布返回空串
content := mininacos.Get("app.yaml")                          // 默认 ns + DEFAULT_GROUP
rate := mininacos.GetConfig("prod", "PAY", "rate.yaml")       // 完整三元组
db := mininacos.Group("prod", "PAY").Get("db.yaml")           // 分组门面，同一注册表

// 强类型热更新：解码成不可变 struct，整体替换（Go 的"指针换指向"）
holder, _ := mininacos.LoadAndListen("app.yaml", decodeAppConfig) // decode func(string)(T,error)
cfg := holder.GetOrDefault(AppConfig{})                       // 任意时刻读最新快照，无锁

// 服务：实例列表 / 直接挑一个（内部订阅一次，推送自动更新）
all := mininacos.Services().Instances("user-service")
if inst, ok := mininacos.Services().Pick("user-service"); ok {
    call(inst.IP, inst.Port)
}
```

注意：`Get` 的空串无法区分"未发布"和"内容就是空"，需要区分用 `holder.Loaded()`；
`Get` 与 `LoadAndListen` 同一 dataId 建议固定一种入口（session 层同一 dataId 后挂监听会接管回调）；
`Services()` 的命名空间跟随 `Init` 配置，跨命名空间请各建 client（或直接用完整 Client）。
可运行演示：`go run ./examples/facade-demo --addr 127.0.0.1:8848 --namespace dev --group testG --data-id testConfig`。

## 进阶：完整 Client 的最小程序（照抄即跑）

先起服务端（mini-nacos 仓库根目录 `go run . --port 8848 --data-dir ./data`），然后你的工程里：

```go
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/trackz11/mini-nacos/sdk/mininacos"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	client, err := mininacos.NewClient("127.0.0.1:8848")
	if err != nil {
		panic(err) // 未开容灾时首连失败即致命；开了 WithFailoverCache 则降级启动
	}
	defer client.Close() // 停心跳 → 尽力注销全部实例 → 关连接

	// 配置：监听热更新（digest 未变不重复回调；Listen 后服务端立即推一次当前值）
	_ = client.Config().Listen("public", "DEFAULT_GROUP", "app.yaml",
		func(e mininacos.ContentEvent) { fmt.Println("config changed:", e.Content) })

	// 读取当前值：监听中的 dataId 直接返回 SDK 本地缓存（由上面的推送维护，
	// 不再发 HTTP）；未监听的 dataId 保持单次 HTTP 拉取语义
	cfg, _ := client.Config().Get(context.Background(), "public", "DEFAULT_GROUP", "app.yaml")
	fmt.Println("current:", cfg.Content)

	// 服务发现：把自己注册成实例（自动心跳，Beat 404 自动重注册）
	_ = client.Naming().Register(ctx, "order-svc", "127.0.0.1", 8080)

	// 订阅别的服务 + 客户端负载均衡
	picker, _ := client.Naming().Subscribe(ctx, "user-svc", nil)

	for {
		select {
		case <-ctx.Done():
			return // Ctrl-C 优雅退出（Close 已 defer）
		case <-time.After(3 * time.Second):
			if inst, ok := picker.Pick(); ok {
				fmt.Printf("call user-svc -> %s:%d\n", inst.IP, inst.Port)
			}
		}
	}
}
```

`go run .` 跑起来后，在 mini-nacos 侧发布/修改配置（`bin/mini-nacos config publish --data-id app.yaml --content 'replicas: 2'` 或控制台配置页编辑），你的进程会立刻打印新内容——这就是接入的全部。

仓库内 `examples/`（demo / subscriber / config-holder）是同一套写法的完整参考，可直接 `go run` 对照。

## 配置读取的缓存语义（Get 与推送的关系）

`Config().Get` 的数据来源由"该 dataId 是否处于监听中"决定，标准姿势 `Listen + Get` 下读请求全部命中本地内存：

```mermaid
flowchart LR
    G["Get(dataId)"] -->|已在 Listen| C["本地缓存<br/>（推送实时维护，零 HTTP）"]
    G -->|未监听| H["HTTP 单次拉取"]
    P["服务端 config.push"] --> C
```

- **监听中**：返回推送维护的本地缓存（含重连后 digest 差异补推的结果）；首个 Get 走一次 HTTP 并把结果播种进缓存，之后不再发请求。灰度发布时白名单内连接拿到的是 beta 内容，与 Listen 回调看到的一致。
- **未监听**：保持单次拉取语义，每次都问服务端（不会缓存陈旧值）。
- 缓存生命周期与订阅绑定：`Unlisten` 后即失效，退回单次拉取。
- 门面层 `Get/GetConfig` 内部就是这套机制（首次访问拉初值 + 挂监听，之后纯内存读），两层读到的是同一份会话缓存所维护的语义。

## 第三步：全局配置热更新的标准姿势（业务代码怎么消费推送）

回调 goroutine 只做「解析 → 换指针」，业务侧随时无锁读快照；**解析失败保留旧值**（坏配置不能清空线上配置）：

```go
type AppConfig struct {           // 不可变：只整体替换，绝不原地改字段
	Replicas int    `json:"replicas"`
	Mode     string `json:"mode"`
}

var config atomic.Pointer[AppConfig]

func init() { config.Store(&AppConfig{}) } // 启动即有零值，任何时刻 Load 都非 nil

func LoadConfig() AppConfig { return *config.Load() } // 业务侧读快照（无锁）

// main 里挂监听：
_ = client.Config().Listen("public", "DEFAULT_GROUP", "app.yaml", func(e mininacos.ContentEvent) {
	cfg, err := parse(e.Content) // json.Unmarshal / yaml.Unmarshal / 简单 kv，按需
	if err != nil {
		log.Printf("bad config, keep last known value: %v", err)
		return
	}
	config.Store(&cfg) // 原子整体替换
})
```

（Java SDK 对应的是 `MiniNacos.loadAndListen` 返回的 `ConfigHolder`，见 sdk/java/README.md；Go 侧的"指针"与 Java 的"持有者"是同一套语义。）

## 可靠性选项

| Option | 作用 | 何时用 |
|---|---|---|
| `WithClientName(name)` | 连接身份（WS 拨号带 `?client=`）：服务端配置推送日志与 `/v1/operator/subscriptions` 快照按它标识本连接；不传回退连接 `ip:port` | 推荐必传——传你自己的服务名，推送排障一眼定位"推给了谁" |
| `WithToken(jwt)` | HTTP 加 `Authorization: Bearer`，WS 拨号加 `?token=` | 服务端 `--auth=true` |
| `WithBackupServers(addr…)` | 网络错误/503 时换机重试一次（写操作幂等，安全） | 多节点集群 |
| `WithFailoverCache(dir)` | 推送落盘最后已知值；服务端全挂时**进程重启也能降级启动**（缓存值 + `FromCache` 回调） | 生产必备 |
| `WithTLSClient(cfg)` | https + wss；必须配 `RootCAs`（服务端 `--tls dev` 导出 `dev-cert.pem`） | TLS 部署 |
| `WithHeartbeatInterval` / `WithBackoff` / `WithPickerStrategy` | 心跳周期 / 重连退避区间 / 负载均衡策略 | 按需调优 |

### 容灾快照的行为边界

快照是**最终一致的最后已知值**：服务端恢复并重连后自动追平；文件按敏感数据处理（0600、原子写），目录由调用方指定。

### SDK 日志

SDK 内部日志输出到 stderr，带 `file:line` 源码前缀，Goland / VS Code 控制台可直接点击跳到打印位置：

```text
2026/10/16 15:04:05 facade.go:142: get public/DEFAULT_GROUP/app.yaml unavailable: …
```

## 与服务端语义的对齐点

- 重复注册 = 更新（幂等）；同实例重复 Register 会先停旧心跳循环。
- `Close()` 主动注销全部实例（总时限 500ms，尽力而为）——滚动发布时先注销再退出，避免摘除延迟。
- 临时实例 15s/30s TTL 是服务端默认（可调），心跳周期默认 5s，留了充足余量。
- 订阅推送携带**全量实例列表**（含健康位与权重）；实例摘除、权重热调、健康翻转都会触发推送，Picker 立即生效；实例调用失败可 `picker.ReportFailure(inst)`（inst 即 `Pick()` 返回的实例）摘除本地可用性 10s。
