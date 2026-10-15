# mini-nacos Java SDK

mini-nacos 的 Java 客户端：**一个客户端一条 WebSocket**，配置监听、服务订阅、ack 全部多路复用；断线自动退避重连并按 digest 差异补推订阅。功能与 Go SDK 一一对应（设计规格见 [docs/design-m9-java-sdk.md](../../docs/design-m9-java-sdk.md)），服务端零改动。

```mermaid
flowchart LR
    APP[业务应用] --> CLIENT[MiniNacosClient]
    CLIENT --> CS[ConfigService<br/>Get · Listen]
    CLIENT --> NS[NamingService<br/>注册 · 心跳 · 订阅]
    NS --> PK[Picker<br/>平滑WRR / 加权随机]
    CS & NS --> HTTP[HttpApi<br/>REST + 多地址容错]
    CS & NS --> SESS[Session<br/>digest去重 · 重放 · 容灾播种]
    SESS --> TRP[一条 WS<br/>重连 · 退避 · ping]
    HTTP & TRP -.-> SRV[mini-nacos 服务端]
```

运行依赖只有 Jackson + SLF4J；Spring 装配为可选依赖，不用 Spring 无任何副作用。

## 快速开始（纯 Java）

```xml
<dependency>
  <groupId>io.github.zelinw</groupId>
  <artifactId>mini-nacos-client</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

先 `mvn install` 装进本地仓库（尚未发布远端仓库）。

```java
try (MiniNacosClient client = MiniNacosClient.create(
        ClientConfig.builder().serverAddr("127.0.0.1:8848").build())) {

    // 配置：单次拉取 + 监听热更新（digest 未变不重复回调）
    client.config().get("app.yaml");
    client.config().listen("app.yaml", ev ->
            System.out.println("config changed: " + ev.content));

    // 服务发现：注册（自动心跳，404 自动重注册）+ 订阅 + 客户端负载均衡
    client.naming().register("order-service", "10.0.0.1", 8080);
    Picker picker = client.naming().subscribe("user-service", null);
    picker.pick().ifPresent(inst -> call(inst.ip, inst.port));
}   // close：停心跳 → 尽力注销全部实例 → 关会话/传输 → 落盘容灾快照
```

回调在会话分发线程上执行，不要在其中做慢操作。

## Spring Boot 接入

引依赖即自动装配 `MiniNacosClient` / `ConfigService` / `NamingService`（Boot 3+，`mininacos` 前缀）：

```yaml
mininacos:
  server-addr: 127.0.0.1:8848
  namespace: public
  failover-cache-dir: /var/lib/myapp/mininacos   # 可选：开启本地容灾
```

```java
@Service
class PriceService {
    private final ConfigService config;
    PriceService(ConfigService config) {   // 直接注入
        this.config = config;
        config.listen("price-rules.yaml", ev -> reload(ev.content));
    }
}
```

上下文关闭时自动调用 `MiniNacosClient.close()`（停心跳、尽力注销、flush 快照），无需手动处理。

非 Boot 的纯 Spring：定义一个 `ClientConfig` @Bean 并标注 `@EnableMiniNacos`。

## 配置项（ClientConfig.Builder / mininacos.*）

| 配置 | 缺省 | 说明 |
|---|---|---|
| `serverAddr` / `server-addr` | 必填 | 服务地址 host:port |
| `backupServers` / `backup-servers` | — | 备份地址；网络错/503 自动换地址重试一次 |
| `namespace` | public | 各 API 未显式传参时的缺省 namespace |
| `token` | — | Bearer token（HTTP 头 + WS query） |
| `heartbeatInterval` / `heartbeat-interval` | 5s | 注册心跳周期 |
| `backoff(min,max)` / `backoff-min`·`backoff-max` | 1s / 30s | WS 重连指数退避区间（±20% 抖动） |
| `pingInterval` / `ping-interval` | 20s | WS ping 周期；读空闲超时 = 3 倍 |
| `requestTimeout` / `request-timeout` | 5s | HTTP 请求与 WS 写/握手超时 |
| `pickerStrategy` / `picker-strategy` | SMOOTH_WRR | 订阅返回的 Picker 策略（RANDOM 可选） |
| `trustCaPem` / `trust-ca-pem` | — | PEM CA 路径；设置即启用 TLS（https/wss） |
| `failoverCacheDir` / `failover-cache-dir` | — | 快照目录；设置即开启本地容灾 |

容灾开启后的行为：首连失败不再报错（降级启动，后台退避重连）；订阅立即以快照最后已知值触发一次 `fromCache=true` 回调；每次推送防抖落盘（0600、原子写）。

## 与 Go SDK 的差异

异常体系（404 → `NotFoundException`）、`Optional<Instance> pick()`、以及一处**有意修正**：Go 版 `Close` 先清心跳表再注销导致注销实际为空操作，Java 版修正为真正逐实例注销。完整清单见 design-m9 §11。

## 接入示例

四种接入方式（纯 Java 手动生命周期 / 纯 Java 全局配置热更新 / Spring Boot 自动装配 / 纯 Spring `@EnableMiniNacos`）的可运行示例在 [examples/java](../../examples/java/README.md)，均支持 `--duration` 定时退出与 Ctrl-C 优雅下线，先 `make install-java` 再按其 README 运行。

## 构建与测试

```bash
cd sdk/java && mvn test    # 或仓库根目录 make test-java；全部离线（内置假 WS/REST 服务端）
```
