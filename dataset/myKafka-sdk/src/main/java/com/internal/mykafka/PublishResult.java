package com.internal.mykafka;

/**
 * Represents the result of a publish operation.
 * Equivalent to Kafka's RecordMetadata.
 */
public class PublishResult {

    private final String streamName;
    private final int partition;
    private final long position;  // equivalent to Kafka's offset
    private final long timestamp;
    private final String messageId; // MyKafka unique - each message gets a UUID

    public PublishResult(String streamName, int partition, long position, long timestamp, String messageId) {
        this.streamName = streamName;
        this.partition = partition;
        this.position = position;
        this.timestamp = timestamp;
        this.messageId = messageId;
    }

    public String getStreamName() { return streamName; }
    public int getPartition() { return partition; }
    public long getPosition() { return position; }
    public long getTimestamp() { return timestamp; }
    public String getMessageId() { return messageId; }

    @Override
    public String toString() {
        return String.format("PublishResult{stream='%s', partition=%d, position=%d, messageId='%s'}",
                streamName, partition, position, messageId);
    }
}
