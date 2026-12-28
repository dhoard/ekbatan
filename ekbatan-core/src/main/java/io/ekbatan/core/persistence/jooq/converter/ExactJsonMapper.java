package io.ekbatan.core.persistence.jooq.converter;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

/**
 * The mapper every JSON column converter reads and writes with: it reads a number with a fraction as
 * a {@link java.math.BigDecimal}, exactly as written, where a plain {@code new ObjectMapper()} reads
 * it as a double - {@code 120.50} would become {@code 120.5}, and digits past about 17 would be lost.
 * Whole numbers are exact either way. Writing is unchanged.
 */
final class ExactJsonMapper {

    static final ObjectMapper INSTANCE = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .build();

    private ExactJsonMapper() {}
}
