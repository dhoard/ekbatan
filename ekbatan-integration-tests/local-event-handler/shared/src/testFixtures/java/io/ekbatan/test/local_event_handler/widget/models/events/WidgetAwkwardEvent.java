package io.ekbatan.test.local_event_handler.widget.models.events;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.ekbatan.core.domain.ModelEvent;
import io.ekbatan.test.local_event_handler.widget.models.Widget;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * An event whose numbers a double cannot hold and whose text has every awkward kind of character -
 * the same values the Rust and Python ports check. {@link BigDecimal#equals} compares the scale too,
 * so {@code 120.50} handed over as {@code 120.5} fails.
 */
public class WidgetAwkwardEvent extends ModelEvent<Widget> {

    /** Persian, an emoji, a quote, a backslash, a newline and U+0001. */
    public static final String TEXT =
            "Persian: \u0633\u0644\u0627\u0645, emoji: \uD83D\uDE42, quotes: \"q\", backslash: \\, newline: \n,"
                    + " control: \u0001";

    public final BigDecimal trailingZero;
    public final BigDecimal eighteenDecimals;
    public final BigDecimal fiftyDecimals;
    public final BigDecimal sixtyDigits;
    public final BigDecimal tiny;
    public final BigDecimal negative;
    public final BigInteger hugeWhole;
    public final long largestLong;
    public final double aDouble;
    public final String text;

    /** The awkward event, for the widget with this id. */
    public WidgetAwkwardEvent(String widgetId) {
        this(
                widgetId,
                null,
                new BigDecimal("120.50"),
                new BigDecimal("0.123456789012345678"),
                new BigDecimal("3.14159265358979323846264338327950288419716939937510"),
                new BigDecimal("123456789012345678901234567890.123456789012345678901234567890"),
                new BigDecimal("0.0000001"),
                new BigDecimal("-0.01"),
                BigInteger.TWO.pow(70),
                Long.MAX_VALUE,
                0.1,
                TEXT);
    }

    @JsonCreator
    WidgetAwkwardEvent(
            @JsonProperty("modelId") String modelId,
            @JsonProperty("modelName") String modelName,
            @JsonProperty("trailingZero") BigDecimal trailingZero,
            @JsonProperty("eighteenDecimals") BigDecimal eighteenDecimals,
            @JsonProperty("fiftyDecimals") BigDecimal fiftyDecimals,
            @JsonProperty("sixtyDigits") BigDecimal sixtyDigits,
            @JsonProperty("tiny") BigDecimal tiny,
            @JsonProperty("negative") BigDecimal negative,
            @JsonProperty("hugeWhole") BigInteger hugeWhole,
            @JsonProperty("largestLong") long largestLong,
            @JsonProperty("aDouble") double aDouble,
            @JsonProperty("text") String text) {
        super(modelId, Widget.class);
        this.trailingZero = trailingZero;
        this.eighteenDecimals = eighteenDecimals;
        this.fiftyDecimals = fiftyDecimals;
        this.sixtyDigits = sixtyDigits;
        this.tiny = tiny;
        this.negative = negative;
        this.hugeWhole = hugeWhole;
        this.largestLong = largestLong;
        this.aDouble = aDouble;
        this.text = text;
    }

    /** {@return each value, by name, for a comparison that names the one that differs} */
    public Map<String, Object> values() {
        var values = new LinkedHashMap<String, Object>();
        values.put("trailingZero", trailingZero);
        values.put("eighteenDecimals", eighteenDecimals);
        values.put("fiftyDecimals", fiftyDecimals);
        values.put("sixtyDigits", sixtyDigits);
        values.put("tiny", tiny);
        values.put("negative", negative);
        values.put("hugeWhole", hugeWhole);
        values.put("largestLong", largestLong);
        values.put("aDouble", aDouble);
        values.put("text", text);
        return values;
    }
}
