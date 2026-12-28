package io.ekbatan.events.streaming.actionevent.json;

import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * Reads {@link ActionEvent#payload} and {@link ActionEvent#actionParams} with every number exactly as
 * written, whatever mapper the consumer reads the {@link ActionEvent} with: a plain
 * {@code new ObjectMapper()} reads a number with a fraction as a double, so {@code 120.50} would
 * reach the consumer as {@code 120.5} and digits past about 17 would be lost.
 */
final class ExactObjectNodeDeserializer extends ValueDeserializer<ObjectNode> {

    // FAIL_ON_TRAILING_TOKENS off: this reads one value out of the middle of the ActionEvent's own
    // JSON, so the rest of that document follows it by design.
    private static final ObjectMapper EXACT = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .disable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    ExactObjectNodeDeserializer() {}

    @Override
    public ObjectNode deserialize(JsonParser parser, DeserializationContext context) {
        return EXACT.readValue(parser, ObjectNode.class);
    }
}
