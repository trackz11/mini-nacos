package io.github.zelinw.mininacos.examples.springboot;

import io.github.zelinw.mininacos.api.ConfigService;
import io.github.zelinw.mininacos.api.NamingService;
import io.github.zelinw.mininacos.api.Picker;
import io.github.zelinw.mininacos.session.Instance;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * 业务侧姿势：构造器注入 {@link ConfigService} 与 {@link NamingService}，直接用，
 * 不关心 client 的创建与销毁（由自动装配托管）。
 */
@Service
public class DemoService {

    private static final String SERVICE_NAME = "boot-demo-svc";

    private final ConfigService config;
    private final NamingService naming;
    private final ScheduledExecutorService pickPool = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "demo-pick-loop");
        t.setDaemon(true);
        return t;
    });
    private final int selfPort = ThreadLocalRandom.current().nextInt(20000, 30000);

    public DemoService(ConfigService config, NamingService naming) {
        this.config = config;
        this.naming = naming;

        // 配置热更新：digest 变化才回调（fromCache=true = 容灾快照兜底）
        config.listen("app.yaml", ev ->
                System.out.println("[cfg ] updated " + ev.dataId + " -> \"" + ev.content
                        + "\" (fromCache=" + ev.fromCache + ")"));

        // 注册自己（SDK 自动心跳保活），并订阅同一服务：推送与 pick 结果肉眼可见
        naming.register(SERVICE_NAME, "127.0.0.1", selfPort);
        System.out.println("[reg ] registered " + SERVICE_NAME + " 127.0.0.1:" + selfPort
                + "（自动心跳；上下文关闭时自动注销）");
        Picker picker = naming.subscribe(SERVICE_NAME, (List<Instance> instances) ->
                System.out.println("[sub ] " + SERVICE_NAME + " changed -> " + instances.size() + " instance(s)"));

        // 周期 pick 模拟客户端负载均衡调用
        pickPool.scheduleAtFixedRate(() -> pickOnce(picker), 1, 1, TimeUnit.SECONDS);
    }

    private void pickOnce(Picker picker) {
        picker.pick().ifPresentOrElse(
                inst -> System.out.println("[pick] " + SERVICE_NAME + " -> " + inst.ip + ":" + inst.port
                        + " (weight=" + (int) inst.weight + ")"),
                () -> System.out.println("[pick] " + SERVICE_NAME + " has no eligible instance yet"));
    }

    @PreDestroy
    void stop() {
        pickPool.shutdownNow();
        // 业务侧自己只停自己的线程；client 的停心跳/注销/flush 快照由
        // MiniNacosClient bean 的 destroyMethod=close 在 context.close() 时自动完成
        System.out.println("[exit] context 关闭 -> 自动触发 MiniNacosClient.close()（停心跳/注销/flush 快照）");
    }
}
