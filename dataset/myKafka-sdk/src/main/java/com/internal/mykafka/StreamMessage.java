package com.internal.mykafka;

/**
 * Represents a single message read from a stream.
 * Equivalent to Kafka's ConsumerRecord.
 *
 * Key naming differences from Kafka:
 * - topic() → streamName()
 * - offset() → position()
 * - ConsumerRecord → StreamMessage
 */
public class StreamMessage<K, V> {

    private final String streamName;
    private final int partition;
    private final long position;
    private final long timestamp;
    private final K key;
    private final V value;
    private final MessageHeaders headers;
    private final String messageId;

    public StreamMessage(String streamName, int partition, long position, long timestamp,
                         K key, V value, MessageHeaders headers, String messageId) {
        this.streamName = streamName;
        this.partition = partition;
        this.position = position;
        this.timestamp = timestamp;
        this.key = key;
        this.value = value;
        this.headers = headers;
        this.messageId = messageId;
    }

    public String streamName() { return streamName; }
    public int partition() { return partition; }
    public long position() { return position; }
    public long timestamp() { return timestamp; }
    public K key() { return key; }
    public V value() { return value; }
    public MessageHeaders headers() { return headers; }
    public String messageId() { return messageId; }

    @Override
    public String toString() {
        return String.format("StreamMessage{stream='%s', partition=%d, position=%d, key=%s}",
                streamName, partition, position, key);
    }
}
