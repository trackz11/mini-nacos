package io.github.zelinw.mininacos.examples.springboot;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;

import java.util.concurrent.TimeUnit;

/**
 * Spring Boot 自动装配接入：classpath 里有 mini-nacos-client 即自动装配
 * {@code MiniNacosClient} / {@code ConfigService} / {@code NamingService} 三个 bean
 * （mininacos.* 前缀配置见 src/main/resources/application.yml）。
 *
 * <p>业务侧只需要构造器注入（见 {@link DemoService}），生命周期全部托管：
 * <ul>
 *   <li>duration 到点：{@code SpringApplication.exit} → close 上下文 →
 *       bean 销毁链自动调用 {@code MiniNacosClient.close()}；</li>
 *   <li>Ctrl-C：Boot 注册的 shutdown hook → context.close() → 同上。
 *       这正是自动装配的演示点——业务代码从头到尾没有手动 create/close。</li>
 * </ul>
 *
 * <p>运行：mvn exec:java -Dexec.mainClass=...springboot.SpringBootDemoApplication
 *   [--duration 30]（或 -Dmininacos.example.duration=30）
 */
@SpringBootApplication
public class SpringBootDemoApplication {

    public static void main(String[] args) {
        // 自退出时长优先级：-Dmininacos.example.duration=N > --duration N > application.yml（默认 30）
        long seconds = Long.getLong("mininacos.example.duration", -1);
        if (seconds < 0) {
            seconds = 30;
            for (int i = 0; i < args.length - 1; i++) {
                if ("--duration".equals(args[i])) {
                    seconds = Long.parseLong(args[i + 1]);
                }
            }
            System.setProperty("mininacos.example.duration", String.valueOf(seconds));
        }

        // run 返回即装配完成（client 已建连/降级，DemoService 已注册+订阅）
        SpringApplication.run(SpringBootDemoApplication.class, args);
        // main 到此返回也没关系：auto-exit 定时线程负责到点退出；
        // Ctrl-C 走 Boot 的 shutdown hook → context.close() → MiniNacosClient.close() → JVM 随守护线程一起退出
    }

    /** 自退出：duration 到点 SpringApplication.exit（close 上下文 → 触发 bean 销毁链 → client.close）。 */
    @Bean
    CommandLineRunner autoExitTimer(ConfigurableApplicationContext ctx,
                                    @Value("${mininacos.example.duration:30}") long durationSeconds) {
        return args -> {
            System.out.println("[boot] " + durationSeconds + "s 后自动退出（Ctrl-C 可提前优雅关闭）");
            Thread timer = new Thread(() -> {
                try {
                    TimeUnit.SECONDS.sleep(durationSeconds);
                } catch (InterruptedException e) {
                    return;
                }
                System.out.println("[exit] duration " + durationSeconds
                        + "s 到点 -> SpringApplication.exit（自动触发 MiniNacosClient.close）");
                System.exit(SpringApplication.exit(ctx));
            }, "demo-auto-exit");
            timer.setDaemon(true); // 不挡 Ctrl-C：守护线程不阻止 JVM 随 shutdown hook 退出
            timer.start();
        };
    }
}
