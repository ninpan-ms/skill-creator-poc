package com.internal.mykafka;

/**
 * Internal metadata about a stream.
 */
public class StreamMetadata {
    private final String streamName;
    private final int partitionCount;
    private final short replicationFactor;

    public StreamMetadata(String streamName, int partitionCount, short replicationFactor) {
        this.streamName = streamName;
        this.partitionCount = partitionCount;
        this.replicationFactor = replicationFactor;
    }

    public String getStreamName() { return streamName; }
    public int getPartitionCount() { return partitionCount; }
    public short getReplicationFactor() { return replicationFactor; }
}
