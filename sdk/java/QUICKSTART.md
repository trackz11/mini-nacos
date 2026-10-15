# 快速开始（QUICKSTART）

把 SDK 接进**你自己的应用**的最短路径。数据模型不清楚的先回 [README](README.md) 的"数据模型"一节——配置的坐标是 `namespace → group → dataId`，服务是 `namespace → serviceName → 实例`。

## 核心字段速查

| 字段 | 含义 | 缺省 | 说明 |
|---|---|---|---|
| `namespace` | 命名空间（环境/租户隔离） | `public` | client 级隔离；配置域 API 传空自动补缺省 |
| `group` | 配置分组 | `DEFAULT_GROUP` | 仅配置域有；服务无 group |
| `dataId` | 一条配置的名字（如 `app.yaml`） | 必填 | 坐标第三级 |
| `serviceName` | 服务名（如 `order-service`） | 必填 | 服务域第二级 |
| digest | 配置内容指纹 | — | SDK 内部用来去重；值不变不回调 |
| `fromCache` | 事件来源标记 | — | `true` = 本地容灾快照兜底，非在线推送 |

## 第一步：引入依赖

SDK 尚未发布远端仓库，先在 mini-nacos 仓库根目录装进本地 `~/.m2`（一次性）：

```bash
make install-java
```

你的应用 pom.xml：

```xml
<dependency>
  <groupId>io.github.zelinw</groupId>
  <artifactId>mini-nacos-client</artifactId>
  <version>0.1.0-SNAPSHOT</version>
</dependency>
```

## 第二步：普通 Java 程序接入

### ① 最傻瓜：按坐标直接取值（SDK 内部缓存 + 自动热更新）

```java
public class App {
    public static void main(String[] args) throws Exception {
        // 启动时一次：单例 client + 自动注册 shutdown hook（停心跳/注销/关连接）
        MiniNacos.init(ClientConfig.builder()
                .serverAddr("127.0.0.1:8848")
                .namespace("public")           // 可省略，默认 public
                .build());

        // 配置：直接拿内容。首次访问自动「拉一次 + 挂监听」，
        // 之后永远走内存；服务端发布/修改后下一次 get 就是新值
        String content = MiniNacos.get("app.yaml");                 // 默认 group
        String rate = MiniNacos.get("prod", "PAY", "rate.yaml");    // 完整三元组

        // 分组门面：固定 (namespace, group) 后按 dataId 取，语义同上
        ConfigGroup pay = MiniNacos.group("prod", "PAY");
        String db = pay.get("db.yaml");

        // 服务：实例列表 / 直接挑一个实例（内部订阅一次，推送自动更新）
        ServiceDirectory svc = MiniNacos.services();
        List<Instance> all = svc.instances("user-service");   // 缓存快照
        svc.pick("user-service").ifPresent(inst ->
                httpCall(inst.ip, inst.port));                // 挑一个健康实例去调用

        // ...你的业务；main 结束前不需要手动 close（hook 已挂），要显式释放就 MiniNacos.close()
    }
}
```

注意两点：首次 `get` 在配置尚未发布时返回 `null`（发布后自动有值，不算错误）；`services()` 的命名空间跟随 init 配置，跨命名空间服务发现请为每个命名空间各 init 一个 client。

### ② 强类型配置对象：loadAndListen + ConfigHolder

配置想映射成不可变 record（推荐业务标准姿势）：

```java
record AppConfig(int replicas, String mode) {}

ConfigHolder<AppConfig> holder = MiniNacos.loadAndListen("app.yaml", AppConfig.class);
AppConfig cfg = holder.getOrDefault(new AppConfig(0, ""));   // 任意时刻读最新快照，无锁
```

变体：`loadAndListen(ns, group, dataId, Class)` 显式坐标；`loadAndListen(dataId, Function<String,T>)` 自定义解析（yaml 等自带解码器，抛异常=保留旧值）；`loadAndListen(dataId, Class, Consumer<T> onChange)` 副作用回调（仅推送替换时触发）。更新语义是**整体替换不可变对象**——这是 Go「指针换指向」的 Java 等价物，别在回调里改字段。

### ③ 进阶：完整 client（注册实例 / 自定义回调 / 精细控制）

```java
try (MiniNacosClient client = MiniNacosClient.create(
        ClientConfig.builder()
                .serverAddr("127.0.0.1:8848")
                .token(jwt)                                       // --auth 服务端
                .backupServers("127.0.0.1:8850")                   // 多地址容错
                .failoverCacheDir(Path.of("/var/lib/app/fo"))      // 容灾快照
                .build())) {

    client.config().listen("app.yaml", ev -> reload(ev.content));  // digest 未变不重复回调
    client.naming().register("order-service", "10.0.0.1", 8080);   // 自动心跳
    Picker picker = client.naming().subscribe("user-service",
            list -> System.out.println("instances changed: " + list.size()));
    picker.pick().ifPresent(inst -> httpCall(inst.ip, inst.port));
    // 调用失败：picker.reportFailure(inst) —— 10s 内不再选中
}   // close：停心跳 → 尽力注销 → 关会话/传输 → flush 快照
```

客户端必须应用级单例（别放方法局部变量，GC 后连接就断了）；回调跑在 SDK 分发线程，勿阻塞。

## 第三步：Spring 接入

### Spring Boot（3+）

引依赖即自动装配，`mininacos.*` 前缀，直接注入：

```yaml
mininacos:
  server-addr: 127.0.0.1:8848
  namespace: public
  failover-cache-dir: /var/lib/app/mininacos   # 可选：容灾
```

```java
@Service
public class PriceService {
    private final ConfigService config;        // 构造器注入，还有 NamingService / MiniNacosClient
    public PriceService(ConfigService config) {
        this.config = config;
        config.listen("price.yaml", ev -> reload(ev.content));
    }
}
```

上下文关闭自动 `MiniNacosClient.close()`（停心跳/注销/flush 快照），你的 main 类一个字不用改。

### 纯 Spring（非 Boot）

```java
@Configuration
@EnableMiniNacos
class AppConfig {
    @Bean
    ClientConfig miniNacosConfig() {
        return ClientConfig.builder().serverAddr("127.0.0.1:8848").build();
    }
}
```

## 方法速查表

| 你要做什么 | 方法 | 层 |
|---|---|---|
| 拿一条配置的当前内容（自动缓存热更新） | `MiniNacos.get(dataId)` / `get(ns, group, dataId)` / `group(ns, group).get(dataId)` | 傻瓜 |
| 强类型配置对象热更新 | `MiniNacos.loadAndListen(...)` → `holder.get()` | 托管 |
| 自定义格式解析 | `loadAndListen(dataId, decoder)` | 托管 |
| 变更副作用回调 | `loadAndListen(dataId, Class, onChange)` | 托管 |
| 拿实例列表 / 挑一个实例 | `MiniNacos.services().instances(svc)` / `.pick(svc)` | 傻瓜 |
| 注册自己 / 注销 | `client.naming().register(...)` / `deregister(...)` | 进阶 |
| 订阅 + 客户端负载均衡 + 失败摘除 | `client.naming().subscribe(...)` → `Picker` | 进阶 |
| 单次拉取配置（不走缓存） | `client.config().get(ns, group, dataId)` | 进阶 |
| 生命周期 | `MiniNacos.init / close`；`MiniNacosClient.create / close`；Boot 上下文自动 | — |

完整可运行示例见 [examples/java](../../examples/java/README.md)（纯 Java ×2 / Spring Boot / 纯 Spring 四种）。
