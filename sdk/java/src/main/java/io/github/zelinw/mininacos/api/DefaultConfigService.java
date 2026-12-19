package io.github.zelinw.mininacos.api;

import io.github.zelinw.mininacos.ClientConfig;
import io.github.zelinw.mininacos.ConfigChangeLog;
import io.github.zelinw.mininacos.session.ContentEvent;
import io.github.zelinw.mininacos.session.Session;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

/**
 * ConfigService 默认实现：Get 走 HTTP，Listen/Unlisten 经会话层。
 * 语义对齐 Go SDK sdk/mininacos/configapi.go；由 MiniNacosClient 装配。
 */
public final class DefaultConfigService implements ConfigService {

    private final ClientConfig config;
    private final HttpApi http;
    private final Session session;
    /** 配置对比日志；null = 未启用（独立构造该服务的单测）。 */
    private final ConfigChangeLog changeLog;

    public DefaultConfigService(ClientConfig config, HttpApi http, Session session) {
        this(config, http, session, null);
    }

    public DefaultConfigService(ClientConfig config, HttpApi http, Session session,
                                ConfigChangeLog changeLog) {
        this.config = config;
        this.http = http;
        this.session = session;
        this.changeLog = changeLog;
    }

    @Override
    public Config get(String namespace, String group, String dataId) {
        // 空参取缺省值（Go Get：客户端缺省 namespace / DEFAULT_GROUP）
        String ns = namespace.isEmpty() ? config.namespace() : namespace;
        String g = group.isEmpty() ? Session.DEFAULT_GROUP : group;
        String path = "/v1/cs/config"
                + "?namespace=" + encode(ns)
                + "&group=" + encode(g)
                + "&dataId=" + encode(dataId);
        Config cfg = http.get(path, Config.class);
        if (changeLog != null) {
            changeLog.record("pull", ns, g, dataId, cfg.content, cfg.digest);
        }
        return cfg;
    }

    @Override
    public Config get(String dataId) {
        return get("", "", dataId);
    }

    @Override
    public void listen(String namespace, String group, String dataId, Consumer<ContentEvent> onChange) {
        // 经会话层订阅（localDigest 传空串 = 无本地已知指纹）；
        // 空参补默认后传给会话层，语义与 Go Listen 一致
        String ns = namespace.isEmpty() ? config.namespace() : namespace;
        String g = group.isEmpty() ? Session.DEFAULT_GROUP : group;
        session.subscribeConfig(ns, g, dataId, "", onChange);
    }

    @Override
    public void listen(String dataId, Consumer<ContentEvent> onChange) {
        listen("", "", dataId, onChange);
    }

    @Override
    public void unlisten(String namespace, String group, String dataId) {
        String ns = namespace.isEmpty() ? config.namespace() : namespace;
        String g = group.isEmpty() ? Session.DEFAULT_GROUP : group;
        session.unsubscribeConfig(ns, g, dataId);
    }

    @Override
    public void unlisten(String dataId) {
        unlisten("", "", dataId);
    }

    /** 查询串按 UTF-8 百分号编码（对应 Go url.Values.Encode）。 */
    private static String encode(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8);
    }
}
