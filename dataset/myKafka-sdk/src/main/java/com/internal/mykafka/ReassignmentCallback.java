package com.internal.mykafka;

import java.util.Collection;

/**
 * Callback for partition reassignment events.
 * Equivalent to Kafka's ConsumerRebalanceListener.
 *
 * In MyKafka, "rebalance" is called "reassignment".
 */
public interface ReassignmentCallback {

    /**
     * Called when partitions are assigned to this reader.
     * Equivalent to Kafka's onPartitionsAssigned.
     */
    void onPartitionsAssigned(Collection<StreamPartition> partitions);

    /**
     * Called when partitions are revoked from this reader.
     * Equivalent to Kafka's onPartitionsRevoked.
     */
    void onPartitionsRevoked(Collection<StreamPartition> partitions);
}
