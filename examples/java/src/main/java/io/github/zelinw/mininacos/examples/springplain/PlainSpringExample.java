package io.github.zelinw.mininacos.examples.springplain;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.api.ConfigService;
import io.github.zelinw.mininacos.spring.EnableMiniNacos;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * 纯 Spring 注解装配接入（非 Boot）：不引 Boot 自动装配，自己声明 {@link ClientConfig}
 * @Bean 并标注 {@link EnableMiniNacos @EnableMiniNacos}，即得 MiniNacosClient /
 * ConfigService / NamingService 三个 bean（destroyMethod=close）。
 *
 * <p>运行：mvn exec:java -Dexec.mainClass=...springplain.PlainSpringExample [--duration 30]
 * duration 到点或 Ctrl-C 后 context.close() → bean 销毁回调 → 自动 client.close()
 * （停心跳/注销/flush 快照），演示纯 Spring 的生命周期接线。
 */
public final class PlainSpringExample {

    /**
     * 装配类：@EnableMiniNacos 导入 SDK 的 MiniNacosConfiguration，
     * 用户只需提供一个 ClientConfig @Bean（server-addr 可被 --addr 覆盖）。
     */
    @Configuration
    @EnableMiniNacos
    static class SpringConfig {

        /** main 里先填好地址再 refresh 上下文。 */
        static volatile String serverAddr = "127.0.0.1:8848";

        @Bean
        ClientConfig miniNacosClientConfig() {
            return ClientConfig.builder().serverAddr(serverAddr).build();
        }
    }

    /** 业务 bean：构造器注入 ConfigService，监听热更新（与 Boot 版的业务写法完全一致）。 */
    @Component
    static class ConfigPrinter {

        ConfigPrinter(ConfigService config,
                      @Value("${mininacos.example.duration:30}") long durationSeconds) {
            config.listen("app.yaml", ev ->
                    // fromCache=true 表示内容来自容灾快照兜底而非在线推送
                    System.out.println("[cfg ] 热更新: \"" + ev.content + "\" (fromCache=" + ev.fromCache + ")"));
            System.out.println("[boot] ConfigPrinter 已注入 ConfigService，正在监听 app.yaml（" + durationSeconds + "s 后自动退出）");
        }
    }

    public static void main(String[] args) throws Exception {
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
        SpringConfig.serverAddr = addr;

        // 注册 @Configuration + @Component，refresh 时完成建连与依赖注入
        AnnotationConfigApplicationContext ctx = new AnnotationConfigApplicationContext();
        ctx.register(SpringConfig.class, ConfigPrinter.class);
        try {
            ctx.refresh();
        } catch (Exception e) {
            System.out.println("[boot] 启动失败（建连被拒？）: " + unwrap(e));
            System.exit(1);
            return;
        }

        // Ctrl-C 优雅退出：close 触发 MiniNacosClient bean 的 destroyMethod=close
        CountDownLatch exit = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            ctx.close();
            exit.countDown();
        }, "shutdown-hook"));

        if (!exit.await(durationSeconds, TimeUnit.SECONDS)) {
            System.out.println("[exit] duration " + durationSeconds + "s 到点 -> context.close()");
        } else {
            System.out.println("[exit] interrupted -> context.close()");
        }
        ctx.close(); // 幂等：演示销毁回调 → MiniNacosClient.close()（停心跳/注销/flush 快照）
        System.out.println("[exit] context 已关闭，client 资源已释放，bye");
    }

    /** 取最内层的原因信息（Spring 会把 bean 创建异常包多层）。 */
    private static String unwrap(Throwable e) {
        while (e.getCause() != null) {
            e = e.getCause();
        }
        return e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
    }

    private PlainSpringExample() {
    }
}
