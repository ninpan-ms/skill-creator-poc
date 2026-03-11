package com.internal.mykafka;

/**
 * Internal message envelope used for wire protocol.
 */
public class MessageEnvelope {
    private String streamName;
    private byte[] key;
    private byte[] payload;
    private MessageHeaders headers;
    private long timestamp;
    private String authToken;

    private MessageEnvelope() {}

    public static Builder builder() { return new Builder(); }

    public String getStreamName() { return streamName; }
    public byte[] getKey() { return key; }
    public byte[] getPayload() { return payload; }
    public MessageHeaders getHeaders() { return headers; }
    public long getTimestamp() { return timestamp; }
    public String getAuthToken() { return authToken; }

    public static class Builder {
        private final MessageEnvelope envelope = new MessageEnvelope();

        public Builder streamName(String streamName) { envelope.streamName = streamName; return this; }
        public Builder key(byte[] key) { envelope.key = key; return this; }
        public Builder payload(byte[] payload) { envelope.payload = payload; return this; }
        public Builder headers(MessageHeaders headers) { envelope.headers = headers; return this; }
        public Builder timestamp(long timestamp) { envelope.timestamp = timestamp; return this; }
        public Builder authToken(String authToken) { envelope.authToken = authToken; return this; }

        public MessageEnvelope build() { return envelope; }
    }
}
