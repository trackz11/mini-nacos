package io.github.zelinw.mininacos;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.core.util.Separators;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * 配置变更对比日志：拉取（pull）/推送（push）获得新配置时，输出 indent=4 的
 * JSON（旧/新 digest 与内容）。同一坐标的拉取与推送共用一份最近已知值状态，
 * 内容相同时不重复打印（例如门面先 HTTP 拉初值、随后订阅立即推同一版本）。
 */
public final class ConfigChangeLog {

    private static final Logger log = LoggerFactory.getLogger(ConfigChangeLog.class);
    private static final DefaultIndenter INDENTER = new DefaultIndenter("    ", "\n");

    private final Map<Key, Known> known = new HashMap<>();

    private record Key(String namespace, String group, String dataId) { }

    private record Known(String content, String digest) { }

    /**
     * 记录一次拉取（source="pull"）或推送（source="push"）到的配置：
     * 与同坐标最近一次已知内容相同则跳过；否则打印对比日志并更新状态。
     */
    public void record(String source, String namespace, String group,
                       String dataId, String content, String digest) {
        String newContent = content == null ? "" : content;
        String newDigest = digest == null ? "" : digest;
        Key key = new Key(namespace, group, dataId);
        Known old;
        synchronized (this) {
            Known prev = known.get(key);
            if (prev != null && Objects.equals(prev.content, newContent)) {
                known.put(key, new Known(newContent, newDigest));
                return;
            }
            old = prev;
            known.put(key, new Known(newContent, newDigest));
        }
        String json = format(source, namespace, group, dataId,
                old == null ? "" : old.digest, newDigest,
                old == null ? null : old.content, newContent);
        log.info("{}", json);
    }

    /**
     * 组装 indent=4 的对比 JSON；oldContent 为 null 表示此前无已知值。
     * 内容本身是合法 JSON 时嵌入 JSON 节点（嵌套缩进便于对比），否则按字符串输出。
     */
    static String format(String source, String namespace, String group, String dataId,
                         String oldDigest, String newDigest,
                         String oldContent, String newContent) {
        ObjectNode root = Json.MAPPER.createObjectNode();
        root.put("source", source);
        root.put("namespace", namespace);
        root.put("group", group);
        root.put("dataId", dataId);
        root.put("oldDigest", oldDigest == null ? "" : oldDigest);
        root.put("newDigest", newDigest == null ? "" : newDigest);
        root.set("oldContent", oldContent == null ? NullNode.getInstance() : contentNode(oldContent));
        root.set("newContent", contentNode(newContent));
        Separators separators = Separators.createDefaultInstance()
                .withObjectFieldValueSpacing(Separators.Spacing.AFTER);
        DefaultPrettyPrinter printer = new DefaultPrettyPrinter(separators)
                .withObjectIndenter(INDENTER)
                .withArrayIndenter(INDENTER);
        try {
            return Json.MAPPER.writer(printer).writeValueAsString(root);
        } catch (JsonProcessingException e) {
            return root.toString(); // 纯树模型不应发生，降级紧凑输出
        }
    }

    /** 合法 JSON 内容按 JSON 节点嵌入，否则按普通字符串输出。 */
    private static JsonNode contentNode(String content) {
        if (content == null) {
            return TextNode.valueOf("");
        }
        if (content.isBlank()) {
            return TextNode.valueOf(content);
        }
        try {
            JsonNode node = Json.MAPPER.readTree(content);
            if (node != null && !node.isMissingNode()) {
                return node;
            }
        } catch (JsonProcessingException ignored) {
            // 非 JSON 内容（yaml/properties/text）：原样作为字符串
        }
        return TextNode.valueOf(content);
    }
}
