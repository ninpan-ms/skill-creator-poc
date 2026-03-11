package com.internal.mykafka;

import java.util.Iterator;
import java.util.List;

/**
 * A batch of messages returned by MyKafkaReader.readBatch().
 * Equivalent to Kafka's ConsumerRecords.
 *
 * Differences from Kafka's ConsumerRecords:
 * - records(topic) → messagesForStream(streamName)
 * - count() → size()
 * - Implements Iterable directly
 */
public class MessageBatch<K, V> implements Iterable<StreamMessage<K, V>> {

    private final List<StreamMessage<K, V>> messages;

    public MessageBatch(List<StreamMessage<K, V>> messages) {
        this.messages = messages;
    }

    /**
     * Get all messages for a specific stream.
     */
    public List<StreamMessage<K, V>> messagesForStream(String streamName) {
        return messages.stream()
                .filter(m -> m.streamName().equals(streamName))
                .toList();
    }

    /**
     * Get all messages for a specific partition.
     */
    public List<StreamMessage<K, V>> messagesForPartition(StreamPartition partition) {
        return messages.stream()
                .filter(m -> m.streamName().equals(partition.streamName()) && m.partition() == partition.partition())
                .toList();
    }

    public int size() {
        return messages.size();
    }

    public boolean isEmpty() {
        return messages.isEmpty();
    }

    @Override
    public Iterator<StreamMessage<K, V>> iterator() {
        return messages.iterator();
    }

    public static <K, V> MessageBatch<K, V> empty() {
        return new MessageBatch<>(List.of());
    }
}
