package com.internal.mykafka.schema;

public class SchemaValidationException extends RuntimeException {
    private final String streamName;
    private final String schemaId;

    public SchemaValidationException(String streamName, String schemaId, String message) {
        super(String.format("Schema validation failed for stream '%s' (schema: %s): %s",
                streamName, schemaId, message));
        this.streamName = streamName;
        this.schemaId = schemaId;
    }

    public String getStreamName() { return streamName; }
    public String getSchemaId() { return schemaId; }
}
