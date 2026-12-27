# Types across ports

Ekbatan also comes in Python and Rust. Services written with any of the three can share events: through the
`eventlog.events` table, and through Kafka as JSON, Avro or Protobuf. This page lists what arrives exactly as it
was written and what changes on the way.

The short rule: use UTC times (`Instant`), ordinary numbers and text, and every value arrives as it left.

## What arrives unchanged

Every port writes an event as JSON text, in the same shapes, and reads those shapes back:

| Value | Written as | Notes |
|---|---|---|
| Text | a JSON string | Every character, including emoji, quotes, new lines and control characters. |
| Whole numbers (`int`, `long`, `BigInteger`) | a JSON number, every digit | Rust holds up to 128 bits. |
| Decimals (`BigDecimal`) | a JSON number, every digit and trailing zero (`120.50`) | Rust holds up to 28 digits; see below. |
| `double` | Java's own text (`0.1`, `1.0E20`) | A `double` holds about 17 digits; that is the type. |
| `NaN`, `Infinity`, `-Infinity` | the text `"NaN"`, `"Infinity"`, `"-Infinity"` | |
| UTC times (`Instant`) | `2026-03-14T10:30:00Z` | Python keeps microseconds; see below. |
| Times without a zone (`LocalDateTime`, `LocalDate`, `LocalTime`) | `2026-03-14T10:30:00.5` | Python keeps microseconds. |
| Lengths of time (`Duration`) | `PT1.5S`, `PT26H3M4.000005S` | Python keeps microseconds. |
| Bytes (`byte[]`) | base64 text | |

## What changes on the way

**Between ports:**

- **Python keeps microseconds.** A time or a `Duration` with nanoseconds reaches Python with them cut off, without a
  warning: `1` nanosecond becomes `0`. Python also stops at the year 9999, and at a `Duration` of 999,999,999 days;
  later ones are refused.
- **Rust keeps 28 digits of a decimal.** Today a longer decimal is rounded to 28 significant digits when Rust reads
  it. Java and Python keep every digit.
- **Times with an offset come back in UTC in Java.** An `OffsetDateTime` such as `2026-03-14T14:00+03:30` is
  written with its offset, and Python and Rust read it back with it. Java reads it with Jackson, which moves it to
  UTC (`2026-03-14T10:30Z`, the same moment) unless the mapper has
  `DateTimeFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE` turned off. See
  [Times with an offset](local-event-handler.md#times-with-an-offset).
- **Zone names never travel.** A `ZonedDateTime` such as `2026-03-14T15:09:26+03:30[Asia/Tehran]` is written with
  its offset only; the name `Asia/Tehran`, and the daylight-saving rules that come with it, are lost. Rust has no
  zone names at all. If the zone matters, keep its name in a text field of its own.
- **Very long numbers.** Java writes a number of any length, but Jackson refuses to read one longer than 1,000
  characters, so Java's own readers and the Avro transform refuse it today.

**In the Kafka formats:**

- **JSON** carries the event's text unchanged.
- **Avro** keeps times to the microsecond, Java to Java too. A `decimal` field comes back at the schema's scale:
  `120.50` arrives as `120.500000000000000000`, the same number. A decimal with more places than the scale holds is
  refused, never rounded.
- **Protobuf** has no decimal type: put a decimal in a `string` field and it arrives as the text the database
  keeps. An empty list and a missing list look the same.

**In the database:**

- PostgreSQL refuses the character `\u0000` in any text, so an action with such an event fails, in every port.
- In Java, `-0.0` in a `double` field comes back as `0.0`.

## Numbers that must keep every digit

Carry them as text: a `String` field holding `"0.1234567890123456789012345678901234567890"`. Text arrives unchanged
in every port and every format, at any length. Turn it into a number where you use it.

## See also

- [Numbers are kept exactly](../database/tables/events.md#numbers-are-kept-exactly) — what each database stores
- [Numbers reach the handler exactly](local-event-handler.md#numbers-reach-the-handler-exactly)
- [Numbers arrive exactly](event-streaming.md#numbers-arrive-exactly) — JSON, Avro and Protobuf

← Back to [Events](README.md)
