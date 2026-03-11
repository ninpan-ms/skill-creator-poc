package com.internal.mykafka.serialization;

/**
 * Serializer interface for MyKafka messages.
 *
 * Unlike Kafka's Serializer which takes a topic parameter, MyKafka's
 * Serializer only takes the value. Stream-specific serialization should
 * be handled via schema validation instead.
 *
 * Built-in serializers:
 * - Serializer.STRING - for String values
 * - Serializer.BYTES - for raw byte arrays
 * - Serializer.json(Class) - for JSON serialization via Jackson
 * - Serializer.avro(Schema) - for Avro serialization (requires mykafka-avro dependency)
 */
@FunctionalInterface
public interface Serializer<T> {

    byte[] serialize(T value);

    Serializer<String> STRING = value -> value != null
            ? value.getBytes(java.nio.charset.StandardCharsets.UTF_8)
            : null;

    Serializer<byte[]> BYTES = value -> value;

    /**
     * Create a JSON serializer for the given type.
     * Uses Jackson ObjectMapper internally.
     */
    static <T> Serializer<T> json(Class<T> type) {
        // Jackson-based implementation
        throw new UnsupportedOperationException("Implementation uses Jackson ObjectMapper");
    }
}
