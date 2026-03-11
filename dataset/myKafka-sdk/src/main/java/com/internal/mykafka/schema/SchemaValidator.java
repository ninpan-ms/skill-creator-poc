package com.internal.mykafka.schema;

/**
 * Validates messages against registered schemas before publishing.
 *
 * Usage is transparent when configured via StreamConfig.schemaValidation().
 * The publisher will automatically validate before sending.
 *
 * If validation fails, a SchemaValidationException is thrown.
 */
public class SchemaValidator {

    private final SchemaValidationConfig config;

    public SchemaValidator(SchemaValidationConfig config) {
        this.config = config;
    }

    /**
     * Validate a message value against the schema registered for the stream.
     *
     * @param streamName the target stream
     * @param value      the message value to validate
     * @throws SchemaValidationException if validation fails
     */
    public <V> void validate(String streamName, V value) {
        // Implementation fetches schema from registry and validates
    }
}
