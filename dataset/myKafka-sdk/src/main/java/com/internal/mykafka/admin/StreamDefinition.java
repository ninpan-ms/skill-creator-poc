package com.internal.mykafka.admin;

import java.time.Duration;

/**
 * Definition for creating a new stream.
 * Equivalent to Kafka's NewTopic.
 */
public class StreamDefinition {

    private final int partitions;
    private final short replicationFactor;
    private final Duration retentionPeriod;
    private final long maxMessageSizeBytes;
    private final boolean compactionEnabled;

    private StreamDefinition(Builder builder) {
        this.partitions = builder.partitions;
        this.replicationFactor = builder.replicationFactor;
        this.retentionPeriod = builder.retentionPeriod;
        this.maxMessageSizeBytes = builder.maxMessageSizeBytes;
        this.compactionEnabled = builder.compactionEnabled;
    }

    public static Builder builder() { return new Builder(); }

    public int getPartitions() { return partitions; }
    public short getReplicationFactor() { return replicationFactor; }
    public Duration getRetentionPeriod() { return retentionPeriod; }
    public long getMaxMessageSizeBytes() { return maxMessageSizeBytes; }
    public boolean isCompactionEnabled() { return compactionEnabled; }

    public static class Builder {
        private int partitions = 6;
        private short replicationFactor = 3;
        private Duration retentionPeriod = Duration.ofDays(7);
        private long maxMessageSizeBytes = 1048576; // 1MB
        private boolean compactionEnabled = false;

        public Builder partitions(int partitions) { this.partitions = partitions; return this; }
        public Builder replicationFactor(int factor) { this.replicationFactor = (short) factor; return this; }
        public Builder retentionPeriod(Duration period) { this.retentionPeriod = period; return this; }
        public Builder maxMessageSizeBytes(long size) { this.maxMessageSizeBytes = size; return this; }
        public Builder compactionEnabled(boolean enabled) { this.compactionEnabled = enabled; return this; }

        public StreamDefinition build() { return new StreamDefinition(this); }
    }
}
