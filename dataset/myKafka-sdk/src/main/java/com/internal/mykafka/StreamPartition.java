package com.internal.mykafka;

/**
 * Represents a specific partition of a stream.
 * Equivalent to Kafka's TopicPartition.
 */
public record StreamPartition(String streamName, int partition) {

    @Override
    public String toString() {
        return streamName + "-" + partition;
    }
}
