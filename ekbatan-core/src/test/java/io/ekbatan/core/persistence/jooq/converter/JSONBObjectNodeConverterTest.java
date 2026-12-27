package io.ekbatan.core.persistence.jooq.converter;

import static net.javacrumbs.jsonunit.assertj.JsonAssertions.assertThatJson;
import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigDecimal;
import org.jooq.JSONB;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

class JSONBObjectNodeConverterTest {

    private final JSONBObjectNodeConverter converter = new JSONBObjectNodeConverter();
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void from_converts_jsonb_to_object_node() {
        // GIVEN
        var jsonb = JSONB.valueOf("{\"name\":\"test\",\"count\":42}");

        // WHEN
        var result = converter.from(jsonb);

        // THEN
        assertThat(result).isNotNull();
        assertThatJson(result).isObject().containsEntry("name", "test").containsEntry("count", 42);
    }

    @Test
    void from_returns_null_for_null() {
        // GIVEN / WHEN / THEN
        assertThat(converter.from(null)).isNull();
    }

    @Test
    void from_returns_null_for_null_data() {
        // GIVEN / WHEN / THEN
        assertThat(converter.from(JSONB.valueOf(null))).isNull();
    }

    @Test
    void to_converts_object_node_to_jsonb() {
        // GIVEN
        var node = objectMapper.createObjectNode().put("key", "value");

        // WHEN
        var result = converter.to(node);

        // THEN
        assertThat(result).isNotNull();
        assertThatJson(result.data()).isObject().containsEntry("key", "value");
    }

    @Test
    void to_returns_null_for_null() {
        // GIVEN / WHEN / THEN
        assertThat(converter.to(null)).isNull();
    }

    @Test
    void round_trip_preserves_value() {
        // GIVEN
        var node = objectMapper.createObjectNode().put("a", 1).put("b", "two");

        // WHEN
        var result = converter.from(converter.to(node));

        // THEN
        assertThat(result).isEqualTo(node);
    }

    @Test
    void from_reads_a_decimal_as_written() {
        // GIVEN - a plain ObjectMapper would read these as doubles: 120.5, 0.12345678901234568
        var text = JSONB.valueOf("{\"amount\":120.50,\"rate\":0.123456789012345678,\"tiny\":1E-7}");

        // WHEN
        var result = converter.from(text);

        // THEN
        assertThat(result.get("amount").decimalValue()).isEqualTo(new BigDecimal("120.50"));
        assertThat(result.get("rate").decimalValue()).isEqualTo(new BigDecimal("0.123456789012345678"));
        assertThat(result.get("tiny").decimalValue()).isEqualTo(new BigDecimal("1E-7"));
    }

    @Test
    void a_copy_writes_the_numbers_back_as_written() {
        // GIVEN
        var text = JSONB.valueOf("{\"amount\":120.50,\"rate\":0.123456789012345678,\"tiny\":1E-7}");

        // WHEN
        var result = converter.to(converter.from(text));

        // THEN
        assertThat(result.data()).isEqualTo(text.data());
    }

    @Test
    void fromType_returns_jsonb() {
        // GIVEN / WHEN / THEN
        assertThat(converter.fromType()).isEqualTo(JSONB.class);
    }

    @Test
    void toType_returns_object_node() {
        // GIVEN / WHEN / THEN
        assertThat(converter.toType()).isEqualTo(ObjectNode.class);
    }
}
