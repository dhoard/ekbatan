package io.ekbatan.core.persistence.jooq.converter;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.math.BigDecimal;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

class TextObjectNodeConverterTest {

    private final TextObjectNodeConverter converter = new TextObjectNodeConverter();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void from_converts_text_to_object_node() {
        // GIVEN
        var text = "{\"name\":\"test\",\"count\":42}";

        // WHEN
        var result = converter.from(text);

        // THEN
        assertThat(result.get("name").asString()).isEqualTo("test");
        assertThat(result.get("count").asInt()).isEqualTo(42);
    }

    @Test
    void from_returns_null_for_null() {
        // GIVEN / WHEN / THEN
        assertThat(converter.from(null)).isNull();
    }

    @Test
    void to_returns_null_for_null() {
        // GIVEN / WHEN / THEN
        assertThat(converter.to(null)).isNull();
    }

    @Test
    void from_reads_a_decimal_as_written() {
        // GIVEN
        var text = "{\"newBalance\":120.50,\"big\":12345678901234567.89}";

        // WHEN
        var result = converter.from(text);

        // THEN
        assertThat(result.get("newBalance").decimalValue()).isEqualTo(new BigDecimal("120.50"));
        assertThat(result.get("newBalance").decimalValue().scale()).isEqualTo(2);
        assertThat(result.get("big").decimalValue()).isEqualTo(new BigDecimal("12345678901234567.89"));
    }

    @Test
    void a_copy_writes_the_text_back_unchanged() {
        // GIVEN - compact JSON as Ekbatan writes it, keys in their own order
        var text = "{\"modelId\":\"w-1\",\"modelName\":\"Wallet\",\"amount\":19.99,\"newBalance\":120.50,"
                + "\"big\":12345678901234567.89,\"large\":12345678.91}";

        // WHEN
        var result = converter.to(converter.from(text));

        // THEN
        assertThat(result).isEqualTo(text);
    }

    @Test
    void to_converts_object_node_to_compact_text() {
        // GIVEN
        var node = objectMapper.createObjectNode().put("b", "two").put("a", new BigDecimal("120.50"));

        // WHEN
        var result = converter.to(node);

        // THEN
        assertThat(result).isEqualTo("{\"b\":\"two\",\"a\":120.50}");
    }

    @Test
    void from_refuses_text_that_is_not_json() {
        // GIVEN / WHEN / THEN
        assertThatThrownBy(() -> converter.from("not json"))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Failed to convert JSON text to ObjectNode");
    }

    @Test
    void fromType_returns_string() {
        // GIVEN / WHEN / THEN
        assertThat(converter.fromType()).isEqualTo(String.class);
    }

    @Test
    void toType_returns_object_node() {
        // GIVEN / WHEN / THEN
        assertThat(converter.toType()).isEqualTo(ObjectNode.class);
    }
}
