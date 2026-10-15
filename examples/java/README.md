# mini-nacos Java SDK 接入示例

同一件事（配置监听 + 服务注册/订阅 + 负载均衡）的四种接入方式。先在仓库根目录 `make install-java`（SDK 尚未发布远端仓库，先装进本地 Maven 仓库）。

以下命令均在 `examples/java` 目录下执行；未指定 mainClass 时缺省跑 DemoExample。

## 1. 纯 Java：手动生命周期（ConfigHolderExample）

全局配置热更新的推荐姿势：`AtomicReference` 整体替换配置对象，回调里只做「解析 → store」，读侧无锁；支持 `--failover <dir>` 容灾降级启动。

```bash
mvn -q exec:java -Dexec.mainClass=io.github.zelinw.mininacos.examples.configholder.ConfigHolderExample \
    -Dexec.args="--addr 127.0.0.1:8848 --duration 30"
# 加 --failover /tmp/mininacos-failover 可体验服务端全挂时的快照兜底
```

```java
try (MiniNacosClient client = MiniNacosClient.create(
        ClientConfig.builder().serverAddr("127.0.0.1:8848").build())) {
    client.config().get("app.yaml");                       // 启动拉一次，快速失败
    client.config().listen("app.yaml", ev -> HOLDER.set(parse(ev.content)));
}   // close：停心跳 → 注销 → flush 容灾快照
```

## 2. 纯 Java：完整交互面（DemoExample，pom 缺省 mainClass）

注册 → 订阅 → 周期 pick → 配置监听 → 优雅下线，一条命令看完 SDK 全部交互面。

```bash
mvn -q exec:java -Dexec.mainClass=io.github.zelinw.mininacos.examples.demo.DemoExample \
    -Dexec.args="--addr 127.0.0.1:8848 --duration 30"
```

```java
client.naming().register("demo-java-svc", "127.0.0.1", port);
Picker picker = client.naming().subscribe("demo-java-svc",
        list -> System.out.println("changed -> " + list.size()));
picker.pick().ifPresent(inst -> call(inst.ip, inst.port)); // 公开字段直接访问
```

## 3. Spring Boot 自动装配（SpringBootDemoApplication）

classpath 有 SDK 即自动装配 `MiniNacosClient`/`ConfigService`/`NamingService`；业务侧只注入，close 由上下文销毁自动完成。

```bash
mvn -q exec:java -Dexec.mainClass=io.github.zelinw.mininacos.examples.springboot.SpringBootDemoApplication \
    -Dexec.args="--duration 30"
```

`application.yml`：

```yaml
mininacos:
  server-addr: 127.0.0.1:8848
  namespace: public
```

```java
@Service
class DemoService {
    DemoService(ConfigService config, NamingService naming) {   // 直接注入
        config.listen("app.yaml", ev -> reload(ev.content));
        naming.register("boot-demo-svc", "127.0.0.1", port);
    }
}   // context.close() 时自动 MiniNacosClient.close()
```

## 4. 纯 Spring 注解装配，非 Boot（PlainSpringExample）

不用 Boot starter 也能拿到托管 bean：一个 `ClientConfig` @Bean + `@EnableMiniNacos`。

```bash
mvn -q exec:java -Dexec.mainClass=io.github.zelinw.mininacos.examples.springplain.PlainSpringExample \
    -Dexec.args="--addr 127.0.0.1:8848 --duration 30"
```

```java
@Configuration
@EnableMiniNacos
static class SpringConfig {
    @Bean ClientConfig miniNacosClientConfig() {
        return ClientConfig.builder().serverAddr("127.0.0.1:8848").build();
    }
}
// context.close() → destroyMethod=close → 停心跳/注销/flush 快照
```

## 备注

- 真机联调：先起服务端并发布配置 `mini-nacos config publish --data-id app.yaml --content 'replicas: 1'`，再观察示例输出。
- 各示例的 `--duration` 到点或 Ctrl-C 都走优雅退出（注销 + close），缺省 30s（ConfigHolderExample 传 0 表示一直跑）。
