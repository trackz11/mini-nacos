package io.github.zelinw.mininacos.session;

/**
 * 一次配置内容推送事件（config.push），或容灾快照播种的兜底回调。
 * 不可变值对象，对应 Go SDK session.ContentEvent。
 */
public final class ContentEvent {

    public final String namespace;
    public final String group;
    public final String dataId;
    public final String content;
    public final String digest;
    /**
     * true 表示内容来自本地容灾快照（最后已知值）而非服务端在线推送（design-m8 §1.3），
     * 应用可据此区分降级兜底与真实变更。
     */
    public final boolean fromCache;

    public ContentEvent(String namespace, String group, String dataId,
                        String content, String digest, boolean fromCache) {
        this.namespace = namespace;
        this.group = group;
        this.dataId = dataId;
        this.content = content;
        this.digest = digest;
        this.fromCache = fromCache;
    }

    @Override
    public String toString() {
        return "ContentEvent{" + namespace + ',' + group + ',' + dataId
                + ", digest=" + digest + ", fromCache=" + fromCache + '}';
    }
}
