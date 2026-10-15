package io.github.zelinw.mininacos.examples.configholder;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.ConfigHolder;
import io.github.zelinw.mininacos.MiniNacos;

import java.nio.file.Path;
import java.time.Duration;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 傻瓜式接入（design-m9 §12 高级门面）：两行完成「加载 + 监听 + 热更新托管」。
 *
 * <p>MiniNacos.init 创建应用级单例 client（自动注册 shutdown hook），
 * loadAndListen 返回的 {@link ConfigHolder} 引用终身不变，任意时刻 get() 拿最新快照；
 * 解析失败 SDK 自动保留旧值（坏配置不清空线上配置）。
 * 手动管理的进阶写法（create/listen/close 自己编排）见 sdk/java/README.md。
 *
 * <p>运行：mvn exec:java -Dexec.mainClass=...configholder.ConfigHolderExample
 *   -- --addr 127.0.0.1:8848 [--failover /tmp/mininacos-failover] [--duration 30]
 * 期间执行 `mini-nacos config publish --data-id app.yaml --content 'replicas: 9'`
 * 可观察快照被整体换成新值。
 */
public final class ConfigHolderExample {

    /** 业务侧消费的配置对象：不可变 record，更新 = 整体替换，绝不原地改字段。 */
    record AppConfig(int replicas, String mode) {
    }

    /** 等价 Go 的 Sscanf：只认行首 "replicas: 数字"；解析不了就抛（SDK 会保留旧值）。 */
    static final Pattern REPLICAS = Pattern.compile("^replicas:\\s*(-?\\d+)");

    static AppConfig parse(String content) {
        Matcher m = REPLICAS.matcher(content.strip());
        if (!m.find()) {
            throw new IllegalArgumentException("unparseable config: " + content);
        }
        return new AppConfig(Integer.parseInt(m.group(1)), "");
    }

    public static void main(String[] args) throws Exception {
        String addr = "127.0.0.1:8848";
        String failoverDir = "";
        String backups = "";
        long durationSeconds = 0; // 0 = 一直跑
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
                .backoff(Duration.ofMillis(500), Duration.ofSeconds(5));
        if (!backups.isBlank()) {
            builder.backupServers(backups.split(","));
        }
        if (!failoverDir.isBlank()) {
            builder.failoverCacheDir(Path.of(failoverDir));
            System.out.println("[boot] 容灾已开启：首连失败将降级启动（快照兜底），后台自动重连");
        }

        // ① 傻瓜式两行：单例初始化（自动 shutdown hook close）+ 加载并监听
        MiniNacos.init(builder.build());
        ConfigHolder<AppConfig> holder = MiniNacos.loadAndListen("app.yaml", ConfigHolderExample::parse);
        System.out.println("[boot] 当前配置: " + holder.getOrDefault(new AppConfig(0, "")));

        // ② 业务读法：任意时刻 get() 拿一致快照，无锁；推送到达 SDK 自动整体替换
        long deadline = durationSeconds > 0 ? System.nanoTime() + durationSeconds * 1_000_000_000L : Long.MAX_VALUE;
        while (System.nanoTime() < deadline) {
            Thread.sleep(2000);
            System.out.println("[read] " + holder.getOrDefault(new AppConfig(0, "")) + "（无锁快照）");
        }
        MiniNacos.close(); // 幂等；duration=0 时由 shutdown hook 触发
        System.out.println("[exit] bye");
    }

    private ConfigHolderExample() {
    }
}
