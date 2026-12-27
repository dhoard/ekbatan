package io.ekbatan.core.persistence.jooq.converter;

import org.jooq.Converter;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ObjectNode;

/**
 * jOOQ converter for a JSON object kept in a text column - MySQL's
 * {@code LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin CHECK (JSON_VALID(...))} - to Jackson 3's
 * {@link ObjectNode}.
 *
 * <p>Bound as plain text: jOOQ's {@code SQLDataType.JSON} binding wraps the value in
 * {@code cast(? as json)} on MySQL, and MySQL then stores its own rendering of the parsed value (keys
 * sorted, spaces added, every fraction a double, {@code 120.50} as {@code 120.5}). Read with
 * {@link DeserializationFeature#USE_BIG_DECIMAL_FOR_FLOATS}, so a decimal is read as written and a copy
 * of the row (the notification fan-out) writes it back the same.
 */
public class TextObjectNodeConverter implements Converter<String, ObjectNode> {

    /** Constructs the converter. */
    public TextObjectNodeConverter() {}

    private static final ObjectMapper OBJECT_MAPPER = ExactJsonMapper.INSTANCE;

    @Override
    public ObjectNode from(String databaseObject) {
        if (databaseObject == null) {
            return null;
        }
        try {
            return OBJECT_MAPPER.readValue(databaseObject, ObjectNode.class);
        } catch (JacksonException e) {
            throw new RuntimeException("Failed to convert JSON text to ObjectNode", e);
        }
    }

    @Override
    public String to(ObjectNode userObject) {
        if (userObject == null) {
            return null;
        }
        try {
            return OBJECT_MAPPER.writeValueAsString(userObject);
        } catch (JacksonException e) {
            throw new RuntimeException("Failed to convert ObjectNode to JSON text", e);
        }
    }

    @Override
    public Class<String> fromType() {
        return String.class;
    }

    @Override
    public Class<ObjectNode> toType() {
        return ObjectNode.class;
    }
}
