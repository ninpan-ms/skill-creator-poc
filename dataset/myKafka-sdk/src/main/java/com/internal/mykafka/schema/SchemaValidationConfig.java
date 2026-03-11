package com.internal.mykafka.schema;

/**
 * Configuration for schema validation.
 *
 * MyKafka has built-in schema validation (unlike Kafka which requires
 * a separate Schema Registry). Schemas are registered per stream and
 * messages are validated before publishing.
 *
 * Schema validation is MANDATORY for streams in the "production" namespace.
 * See: company coding standard CS-MSG-003
 */
public class SchemaValidationConfig {

    private final String registryUrl;
    private final boolean strictMode;
    private final boolean allowBackwardCompatibleChanges;

    private SchemaValidationConfig(String registryUrl, boolean strictMode, boolean allowBackwardCompatibleChanges) {
        this.registryUrl = registryUrl;
        this.strictMode = strictMode;
        this.allowBackwardCompatibleChanges = allowBackwardCompatibleChanges;
    }

    public static SchemaValidationConfig fromRegistry(String registryUrl) {
        return new SchemaValidationConfig(registryUrl, true, true);
    }

    public static SchemaValidationConfig fromRegistry(String registryUrl, boolean strictMode) {
        return new SchemaValidationConfig(registryUrl, strictMode, true);
    }

    public String getRegistryUrl() { return registryUrl; }
    public boolean isStrictMode() { return strictMode; }
    public boolean isAllowBackwardCompatibleChanges() { return allowBackwardCompatibleChanges; }
}
