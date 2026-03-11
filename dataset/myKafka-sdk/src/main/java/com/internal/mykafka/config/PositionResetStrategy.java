package com.internal.mykafka.config;

/**
 * Position reset strategy for reader groups.
 * Equivalent to Kafka's auto.offset.reset.
 *
 * - EARLIEST: start reading from the beginning of the stream (Kafka: "earliest")
 * - LATEST: start reading from the end of the stream (Kafka: "latest")
 * - NONE: throw exception if no committed position exists (Kafka: "none")
 */
public enum PositionResetStrategy {
    EARLIEST,
    LATEST,
    NONE
}
