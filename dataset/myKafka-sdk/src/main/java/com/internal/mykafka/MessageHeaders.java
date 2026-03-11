package com.internal.mykafka;

import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * Message headers for MyKafka messages.
 * Similar to Kafka's Headers but uses a Map-based API instead of Iterable<Header>.
 *
 * IMPORTANT: In MyKafka, header values are always Strings (not byte[] like in Kafka).
 * This is a deliberate design choice for simplicity and debugging.
 *
 * Required headers for compliance (automatically added if missing):
 * - "mk-origin-service": the publishing service name
 * - "mk-correlation-id": correlation ID for tracing
 * - "mk-timestamp": ISO-8601 timestamp
 */
public class MessageHeaders {

    public static final String HEADER_ORIGIN_SERVICE = "mk-origin-service";
    public static final String HEADER_CORRELATION_ID = "mk-correlation-id";
    public static final String HEADER_TIMESTAMP = "mk-timestamp";
    public static final String HEADER_SCHEMA_VERSION = "mk-schema-version";
    public static final String HEADER_CONTENT_TYPE = "mk-content-type";

    private final Map<String, String> headers;

    private MessageHeaders(Map<String, String> headers) {
        this.headers = Collections.unmodifiableMap(new LinkedHashMap<>(headers));
    }

    public static MessageHeaders empty() {
        return new MessageHeaders(Map.of());
    }

    public static Builder builder() {
        return new Builder();
    }

    public String get(String key) {
        return headers.get(key);
    }

    public boolean containsKey(String key) {
        return headers.containsKey(key);
    }

    public Map<String, String> toMap() {
        return headers;
    }

    public int size() {
        return headers.size();
    }

    public static class Builder {
        private final Map<String, String> headers = new LinkedHashMap<>();

        public Builder add(String key, String value) {
            headers.put(key, value);
            return this;
        }

        public Builder correlationId(String correlationId) {
            headers.put(HEADER_CORRELATION_ID, correlationId);
            return this;
        }

        public Builder originService(String serviceName) {
            headers.put(HEADER_ORIGIN_SERVICE, serviceName);
            return this;
        }

        public Builder schemaVersion(String version) {
            headers.put(HEADER_SCHEMA_VERSION, version);
            return this;
        }

        public MessageHeaders build() {
            return new MessageHeaders(headers);
        }
    }
}
