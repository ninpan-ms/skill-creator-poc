package com.internal.mykafka.config;

/**
 * Isolation level for transactional reads.
 *
 * READ_COMMITTED - only read committed messages (default, recommended)
 * READ_UNCOMMITTED - read all messages including uncommitted
 */
public enum IsolationLevel {
    READ_COMMITTED,
    READ_UNCOMMITTED
}
