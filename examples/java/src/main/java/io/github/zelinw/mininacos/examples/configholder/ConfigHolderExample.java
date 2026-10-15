package io.github.zelinw.mininacos.examples.configholder;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.MiniNacosClient;
import io.github.zelinw.mininacos.NotFoundException;
import io.github.zelinw.mininacos.session.ContentEvent;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 纯 Java 接入（对标 Go examples/config-holder）：演示「全局配置对象热更新」的推荐姿势。
 *
 * <p>要点：
 * <ul>
 *   <li>手动管理生命周期：{@link MiniNacosClient#create(ClientConfig)} + close；</li>
 *   <li>全局配置用 {@link AtomicReference} 整体替换（copy-on-write），读侧无锁；</li>
 *   <li>回调里只做「解析 → store 新对象」，解析失败保留旧值（坏配置不清空线上配置）。</li>
 * </ul>
 *
 * <p>运行：mvn exec:java -Dexec.mainClass=...configholder.ConfigHolderExample
 *   -- --addr 127.0.0.1:8848 [--failover /tmp/mininacos-failover] [--duration 30]
 * 期间执行 `mini-nacos config publish --data-id app.yaml --content 'replicas: 9'`
 * 可观察全局对象被整体换成新值。
 */
public final class ConfigHolderExample {

    /**
     * 业务侧真正消费的配置对象：不可变（record），更新 = 用新对象整体替换旧对象，
     * 而不是改字段。解析规则与 Go 版一致：只认 "replicas: N"，mode 不识别（保持零值）。
     */
    record AppConfig(int replicas, String mode) {
    }

    /** 全局配置持有者：启动即初始化零值对象，任何时刻 get() 都非 null。 */
    private static final AtomicReference<AppConfig> HOLDER = new AtomicReference<>(new AppConfig(0, ""));

    /** 读当前配置快照（无锁；拿到的是完整对象，不会被半更新污染）。 */
    static AppConfig load() {
        return HOLDER.get();
    }

    /** 等价 Go 的 Sscanf(content, "replicas: %d", ...)：只认行首 "replicas: 数字"。 */
    static final Pattern REPLICAS = Pattern.compile("^replicas:\\s*(-?\\d+)");

    /** 解析并整体替换；解析失败返回 null（保留旧值，坏配置不应清空线上配置）。 */
    static AppConfig parse(String content) {
        Matcher m = REPLICAS.matcher(content.strip());
        if (!m.find()) {
            return null;
        }
        return new AppConfig(Integer.parseInt(m.group(1)), "");
    }

    public static void main(String[] args) throws Exception {
        // 手写参数解析（风格照 Go main.go 的 for 循环）
        String addr = "127.0.0.1:8848";
        String failoverDir = "";
        String backups = "";
        long durationSeconds = 0; // 0 = 一直跑，演示用传 --duration 30
        for (int i = 0; i < args.length - 1; i++) {
            switch (args[i]) {
                case "--addr" -> addr = args[i + 1];
                case "--failover" -> failoverDir = args[i + 1];
                case "--backups" -> backups = args[i + 1];
                case "--duration" -> durationSeconds = Long.parseLong(args[i + 1]);
                default -> {
                }
            }
        }

        ClientConfig.Builder builder = ClientConfig.builder()
                .serverAddr(addr)
                .heartbeatInterval(Duration.ofSeconds(5))
                .backoff(Duration.ofMillis(500), Duration.ofSeconds(5));
        if (!backups.isBlank()) {
            // 备份地址：当前地址网络错/503 时自动换地址重试
            builder.backupServers(backups.split(","));
        }
        if (!failoverDir.isBlank()) {
            // 容灾快照：服务端全挂时以本地最后已知值降级启动（design-m8 §1）
            builder.failoverCacheDir(Path.of(failoverDir));
            System.out.println("[boot] 容灾已开启：首连失败将降级启动（订阅以快照最后已知值兜底），后台自动重连");
        }

        CountDownLatch exit = new CountDownLatch(1);
        MiniNacosClient client;
        try {
            client = MiniNacosClient.create(builder.build());
        } catch (Exception e) {
            System.out.println("[boot] connect failed: " + e.getMessage());
            System.out.println("[boot] 未开容灾时建连失败即退出；可加 --failover <dir> 体验降级启动");
            System.exit(1);
            return;
        }
        // Ctrl-C 优雅退出：close = 停心跳 → 尽力注销 → 关会话/传输 → flush 快照
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            client.close();
            exit.countDown();
        }, "shutdown-hook"));

        // ① 启动即拉一次，快速失败（服务端不可用/配置不存在当场暴露）
        try {
            String content = client.config().get("app.yaml").content;
            AppConfig cfg = parse(content);
            if (cfg != null) {
                HOLDER.set(cfg);
            } else {
                System.out.println("[cfg ] 初始配置解析失败（保留零值）: " + content);
            }
        } catch (NotFoundException e) {
            System.out.println("[cfg ] app.yaml 尚未发布（继续监听，配置出现后会被推送）");
        } catch (Exception e) {
            // 降级/重连期间拉取失败同 Go 版处理：打印并继续监听（重连后自动追平，或以快照兜底）
            System.out.println("[cfg ] 初始拉取失败（继续监听）: " + e.getMessage());
        }

        // ② 监听热更新：digest 变化才回调；回调里只做「解析 → store 新对象」
        client.config().listen("app.yaml", (ContentEvent ev) -> {
            AppConfig cfg = parse(ev.content);
            if (cfg == null) {
                System.out.println("[cfg ] 更新被拒绝（保留旧值）: " + ev.content);
                return;
            }
            HOLDER.set(cfg);
            String src = ev.fromCache ? "容灾快照" : "推送"; // fromCache=true = 快照兜底而非在线推送
            System.out.println("[cfg ] 热更新生效（" + src + "）: replicas=" + cfg.replicas());
        });
        System.out.println("[boot] 当前配置: replicas=" + load().replicas());

        // ③ 业务读法：任意时刻 load() 拿一致快照，无锁
        long deadlineNanos = durationSeconds > 0 ? System.nanoTime() + durationSeconds * 1_000_000_000L : Long.MAX_VALUE;
        try {
            while (true) {
                if (exit.await(2, java.util.concurrent.TimeUnit.SECONDS)) {
                    System.out.println("[exit] bye");
                    break;
                }
                System.out.println("[read] replicas=" + load().replicas() + "（无锁快照）");
                if (System.nanoTime() >= deadlineNanos) {
                    System.out.println("[exit] duration reached");
                    break;
                }
            }
        } finally {
            client.close();
        }
    }

    private ConfigHolderExample() {
    }
}
