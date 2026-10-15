package io.github.zelinw.mininacos.examples.demo;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.MiniNacosClient;
import io.github.zelinw.mininacos.api.Picker;
import io.github.zelinw.mininacos.api.RegisterOptions;
import io.github.zelinw.mininacos.session.ContentEvent;
import io.github.zelinw.mininacos.session.Instance;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * 纯 Java 接入（对标 Go examples/demo）：演示 SDK 的完整交互面。
 *
 * <p>注册实例（自动心跳保活）→ 订阅服务 + 客户端负载均衡 → 配置读取与热更新监听 → 优雅下线。
 *
 * <p>运行：mvn exec:java -Dexec.mainClass=...demo.DemoExample -- --addr 127.0.0.1:8848 --duration 30
 * 期间在另一终端发布配置或注册对端实例，订阅变更与 pick 结果肉眼可见：
 * <pre>
 *   mini-nacos config publish --server 127.0.0.1:8848 --data-id app.yaml --content 'replicas: 1'
 *   curl -X POST localhost:8848/v1/ns/instance -H 'Content-Type: application/json' \
 *        -d '{"serviceName":"demo-java-svc","ip":"10.0.0.2","port":8080}'
 * </pre>
 */
public final class DemoExample {

    public static void main(String[] args) throws Exception {
        // 手写参数解析，风格照 Go examples/demo
        String addr = "127.0.0.1:8848";
        long durationSeconds = 30;
        for (int i = 0; i < args.length - 1; i++) {
            switch (args[i]) {
                case "--addr" -> addr = args[i + 1];
                case "--duration" -> durationSeconds = Long.parseLong(args[i + 1]);
                default -> {
                }
            }
        }
        String serviceName = "demo-java-svc";
        String dataId = "app.yaml";

        // 1. 建连：一条 WebSocket + 一个 HTTP 客户端
        MiniNacosClient client;
        try {
            client = MiniNacosClient.create(ClientConfig.builder()
                    .serverAddr(addr)
                    .heartbeatInterval(Duration.ofSeconds(2)) // 演示用更密的心跳（默认 5s）
                    .backoff(Duration.ofMillis(500), Duration.ofSeconds(3))
                    .build());
        } catch (Exception e) {
            System.out.println("[conn] connect failed: " + e.getMessage());
            System.out.println("[conn] 未开容灾时建连失败即退出（可参考 ConfigHolderExample 的 --failover 降级启动）");
            System.exit(1);
            return;
        }
        System.out.println("[conn] connected to " + addr);

        CountDownLatch exit = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(exit::countDown, "shutdown-hook"));

        // 2. 注册自己为实例：SDK 自动心跳保活；beat 404 会自动重注册
        String selfIp = "127.0.0.1";
        int selfPort = ThreadLocalRandom.current().nextInt(20000, 30000);
        try {
            client.naming().register(serviceName, selfIp, selfPort, RegisterOptions.builder()
                    .weight(2)
                    .metadata(Map.of("app", "demo-java"))
                    .build());
        } catch (Exception e) {
            System.out.println("[reg ] register failed: " + e.getMessage());
            client.close();
            System.exit(1);
            return;
        }
        System.out.println("[reg ] registered " + serviceName + " " + selfIp + ":" + selfPort
                + " (weight=2), heartbeat auto every 2s");

        // 3. 订阅服务：实例变化自动推送，Picker 做平滑加权轮询
        Picker picker = client.naming().subscribe(serviceName, (Consumer<List<Instance>>) instances ->
                System.out.println("[sub ] " + serviceName + " changed -> " + instances.size() + " instance(s)"));

        // 4. 配置：一次性拉取 + 热更新监听（digest 去重，断线重连自动补齐）
        try {
            String content = client.config().get(dataId).content;
            System.out.println("[cfg ] initial content of " + dataId + ": \"" + content + "\"");
        } catch (Exception e) {
            // 不存在或瞬时失败都不阻塞演示（对齐 Go demo：打印后等待推送）
            System.out.println("[cfg ] " + dataId + " not published yet (" + e.getMessage() + "), waiting for push...");
        }
        client.config().listen(dataId, (ContentEvent ev) ->
                // fromCache=true 表示内容来自容灾快照兜底而非在线推送
                System.out.println("[cfg ] updated " + ev.dataId + " -> \"" + ev.content + "\" (fromCache=" + ev.fromCache + ")"));

        // 5. 主循环：每秒 Pick 一个实例模拟调用；duration 到点或 Ctrl-C 后优雅下线
        long deadlineNanos = System.nanoTime() + durationSeconds * 1_000_000_000L;
        try {
            while (true) {
                if (exit.await(1, TimeUnit.SECONDS) || System.nanoTime() >= deadlineNanos) {
                    System.out.println(exit.getCount() == 0 ? "[exit] interrupted" : "[exit] duration reached");
                    break;
                }
                picker.pick().ifPresentOrElse(
                        inst -> System.out.println("[pick] " + serviceName + " -> " + inst.ip + ":" + inst.port
                                + " (weight=" + (int) inst.weight + ")"),
                        () -> System.out.println("[pick] " + serviceName + " has no eligible instance yet"));
            }
        } finally {
            // 优雅下线：先注销，再 close（close 也会尽力注销残余实例并停止心跳 → 落盘容灾快照）
            try {
                client.naming().deregister(serviceName, selfIp, selfPort);
            } catch (Exception e) {
                System.out.println("[reg ] deregister: " + e.getMessage());
            }
            System.out.println("[reg ] " + serviceName + " " + selfIp + ":" + selfPort + " 已注销下线");
            client.close();
        }
    }

    private DemoExample() {
    }
}
