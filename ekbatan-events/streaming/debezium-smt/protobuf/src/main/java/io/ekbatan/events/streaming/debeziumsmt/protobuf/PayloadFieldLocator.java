package io.ekbatan.events.streaming.debeziumsmt.protobuf;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.util.JsonFormat;
import java.io.IOException;

/**
 * Finds the payload field a descriptor can't take, after protobuf refused the whole payload.
 * Protobuf's own error often names neither the field nor the reason (for a
 * {@code google.protobuf.Duration} given a JSON array it is {@code InvalidProtocolBufferException}
 * with no message). Each field is tried on its own, the same way the whole payload was, and nested
 * messages and list elements are looked into, so the answer is the innermost field that fails. The
 * value itself is never repeated: event payloads may hold what logs must not.
 */
final class PayloadFieldLocator {

    private PayloadFieldLocator() {}

    /**
     * {@return a description of the first field that can't take its value, such as
     * {@code field 'pickup.minutes' (int64) can't take a JSON array}, or {@code null} when no single
     * field is to blame}
     */
    static String locate(Descriptor descriptor, String payloadJson) {
        final JsonElement root;
        try {
            root = JsonParser.parseString(payloadJson);
        } catch (RuntimeException e) {
            return null;
        }
        return root.isJsonObject() ? inMessage(descriptor, root.getAsJsonObject(), "") : null;
    }

    private static String inMessage(Descriptor descriptor, JsonObject object, String prefix) {
        for (var member : object.entrySet()) {
            final var field = fieldNamed(descriptor, member.getKey());
            if (field == null) {
                continue; // unknown fields are ignored when the payload is encoded
            }
            final var path = prefix + field.getName();
            if (takes(descriptor, member.getKey(), member.getValue())) {
                continue;
            }
            final var deeper = inValue(descriptor, member.getKey(), field, member.getValue(), path);
            return deeper != null ? deeper : describe(field, path, member.getValue());
        }
        return null;
    }

    /** Looks inside a message field, or a list of messages, for the field that fails. */
    private static String inValue(Descriptor owner, String key, FieldDescriptor field, JsonElement value, String path) {
        if (field.getJavaType() != FieldDescriptor.JavaType.MESSAGE
                || field.isMapField()
                || field.getMessageType().getFile().getPackage().equals("google.protobuf")) {
            return null;
        }
        if (field.isRepeated()) {
            if (!value.isJsonArray()) {
                return null;
            }
            final var elements = value.getAsJsonArray();
            for (int i = 0; i < elements.size(); i++) {
                final var element = elements.get(i);
                final var one = new JsonArray();
                one.add(element);
                if (takes(owner, key, one)) {
                    continue;
                }
                final var elementPath = path + "[" + i + "]";
                if (element.isJsonObject()) {
                    final var deeper = inMessage(field.getMessageType(), element.getAsJsonObject(), elementPath + ".");
                    if (deeper != null) {
                        return deeper;
                    }
                }
                return describe(field, elementPath, element);
            }
            return null;
        }
        return value.isJsonObject() ? inMessage(field.getMessageType(), value.getAsJsonObject(), path + ".") : null;
    }

    /** Whether {@code descriptor} takes {@code {key: value}}, read as the whole payload is. */
    private static boolean takes(Descriptor descriptor, String key, JsonElement value) {
        final var single = new JsonObject();
        single.add(key, value);
        try {
            JsonFormat.parser().ignoringUnknownFields().merge(single.toString(), DynamicMessage.newBuilder(descriptor));
            return true;
        } catch (IOException | RuntimeException e) {
            return false;
        }
    }

    private static FieldDescriptor fieldNamed(Descriptor descriptor, String key) {
        final var byName = descriptor.findFieldByName(key);
        if (byName != null) {
            return byName;
        }
        for (var field : descriptor.getFields()) {
            if (field.getJsonName().equals(key)) {
                return field;
            }
        }
        return null;
    }

    private static String describe(FieldDescriptor field, String path, JsonElement value) {
        return "field '" + path + "' (" + typeOf(field, path.endsWith("]")) + ") can't take " + kindOf(value);
    }

    private static String typeOf(FieldDescriptor field, boolean oneElement) {
        final String type;
        if (field.isMapField()) {
            type = "map";
        } else if (field.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
            type = field.getMessageType().getFullName();
        } else if (field.getJavaType() == FieldDescriptor.JavaType.ENUM) {
            type = field.getEnumType().getFullName();
        } else {
            type = field.getType().name().toLowerCase(java.util.Locale.ROOT);
        }
        return field.isRepeated() && !field.isMapField() && !oneElement ? "repeated " + type : type;
    }

    private static String kindOf(JsonElement value) {
        if (value.isJsonNull()) {
            return "null";
        }
        if (value.isJsonArray()) {
            return "a JSON array";
        }
        if (value.isJsonObject()) {
            return "a JSON object";
        }
        final var primitive = value.getAsJsonPrimitive();
        if (primitive.isBoolean()) {
            return "a JSON true or false";
        }
        return primitive.isNumber() ? "a JSON number" : "a JSON string";
    }
}
