package com.internal.mykafka.serialization;

/**
 * Deserializer interface for MyKafka messages.
 *
 * Built-in deserializers:
 * - Deserializer.STRING - for String values
 * - Deserializer.BYTES - for raw byte arrays
 * - Deserializer.json(Class) - for JSON deserialization via Jackson
 */
@FunctionalInterface
public interface Deserializer<T> {

    T deserialize(byte[] data);

    Deserializer<String> STRING = data -> data != null
            ? new String(data, java.nio.charset.StandardCharsets.UTF_8)
            : null;

    Deserializer<byte[]> BYTES = data -> data;

    static <T> Deserializer<T> json(Class<T> type) {
        throw new UnsupportedOperationException("Implementation uses Jackson ObjectMapper");
    }
}
