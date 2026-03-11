package com.internal.mykafka;

/**
 * Callback for position commit results.
 */
@FunctionalInterface
public interface PositionCommitCallback {
    void onComplete(java.util.Map<StreamPartition, Long> positions, Exception exception);
}
