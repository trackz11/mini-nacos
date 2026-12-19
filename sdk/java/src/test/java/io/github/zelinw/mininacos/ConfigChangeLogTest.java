package io.github.zelinw.mininacos;

import com.fasterxml.jackson.databind.JsonNode;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** ConfigChangeLog：indent=4 对比 JSON、合法 JSON 内容嵌套、非 JSON 内容按字符串。 */
class ConfigChangeLogTest {

    @Test
    void formatRendersIndent4JsonWithParsedJsonContents() throws Exception {
        String json = ConfigChangeLog.format("push", "public", "DEFAULT_GROUP", "app.json",
                "d1", "d2", "{\"replicas\":1}", "{\"replicas\":2}");

        assertThat(json).contains("\n    \"source\": \"push\"");
        assertThat(json).contains("\n    \"oldContent\": {\n        \"replicas\": 1\n    }");
        assertThat(json).contains("\n    \"newContent\": {\n        \"replicas\": 2\n    }");

        JsonNode node = Json.MAPPER.readTree(json);
        assertThat(node.get("source").asText()).isEqualTo("push");
        assertThat(node.get("namespace").asText()).isEqualTo("public");
        assertThat(node.get("group").asText()).isEqualTo("DEFAULT_GROUP");
        assertThat(node.get("dataId").asText()).isEqualTo("app.json");
        assertThat(node.get("oldDigest").asText()).isEqualTo("d1");
        assertThat(node.get("newDigest").asText()).isEqualTo("d2");
        assertThat(node.get("oldContent").get("replicas").asInt()).isEqualTo(1);
        assertThat(node.get("newContent").get("replicas").asInt()).isEqualTo(2);
    }

    @Test
    void formatKeepsNonJsonContentAsStringAndUsesNullWhenOldUnknown() throws Exception {
        String json = ConfigChangeLog.format("pull", "public", "DEFAULT_GROUP", "app.yaml",
                "", "d1", null, "replicas: 3");

        JsonNode node = Json.MAPPER.readTree(json);
        assertThat(node.get("oldDigest").asText()).isEmpty();
        assertThat(node.get("oldContent").isNull()).isTrue();
        assertThat(node.get("newContent").isTextual()).isTrue();
        assertThat(node.get("newContent").asText()).isEqualTo("replicas: 3");
        assertThat(json).contains("\n    \"newContent\": \"replicas: 3\"");
    }

    @Test
    void recordSkipsSameContentAndLogsOnChange() {
        ConfigChangeLog changeLog = new ConfigChangeLog();
        changeLog.record("pull", "public", "DEFAULT_GROUP", "app.yaml", "v1", "d1");
        changeLog.record("push", "public", "DEFAULT_GROUP", "app.yaml", "v1", "d1"); // 同内容：跳过
        changeLog.record("push", "public", "DEFAULT_GROUP", "app.yaml", "v2", "d2");
        changeLog.record("push", "public", "DEFAULT_GROUP", "app.yaml", null, null); // null 安全
        changeLog.record("pull", "public", "DEFAULT_GROUP", "other.yaml", "", "d3"); // 空内容首次
    }
}
