package com.internal.mykafka.config;

import java.time.Duration;

/**
 * Configuration for a reader group (equivalent to Kafka consumer group).
 *
 * Key differences from Kafka ConsumerConfig:
 * - "group.id" → readerGroupId
 * - "auto.offset.reset" → autoPositionReset (uses PositionResetStrategy enum)
 * - "enable.auto.commit" → enableAutoCommit
 * - "max.poll.records" → maxBatchSize
 * - "max.poll.interval.ms" → maxReadInterval
 * - "session.timeout.ms" → sessionTimeout
 * - "heartbeat.interval.ms" → heartbeatInterval
 *
 * Example:
 * <pre>{@code
 *   ReaderGroupConfig config = ReaderGroupConfig.builder()
 *       .readerGroupId("order-processor-group")
 *       .autoPositionReset(PositionResetStrategy.EARLIEST)
 *       .enableAutoCommit(false)
 *       .maxBatchSize(100)
 *       .sessionTimeout(Duration.ofSeconds(30))
 *       .build();
 * }</pre>
 */
public class ReaderGroupConfig {

    private final String readerGroupId;
    private final PositionResetStrategy autoPositionReset;
    private final boolean enableAutoCommit;
    private final Duration autoCommitInterval;
    private final int maxBatchSize;
    private final Duration maxReadInterval;
    private final Duration sessionTimeout;
    private final Duration heartbeatInterval;
    private final IsolationLevel isolationLevel;

    private ReaderGroupConfig(Builder builder) {
        this.readerGroupId = builder.readerGroupId;
        this.autoPositionReset = builder.autoPositionReset;
        this.enableAutoCommit = builder.enableAutoCommit;
        this.autoCommitInterval = builder.autoCommitInterval;
        this.maxBatchSize = builder.maxBatchSize;
        this.maxReadInterval = builder.maxReadInterval;
        this.sessionTimeout = builder.sessionTimeout;
        this.heartbeatInterval = builder.heartbeatInterval;
        this.isolationLevel = builder.isolationLevel;
    }

    public static Builder builder() {
        return new Builder();
    }

    // Getters
    public String getReaderGroupId() { return readerGroupId; }
    public PositionResetStrategy getAutoPositionReset() { return autoPositionReset; }
    public boolean isEnableAutoCommit() { return enableAutoCommit; }
    public Duration getAutoCommitInterval() { return autoCommitInterval; }
    public int getMaxBatchSize() { return maxBatchSize; }
    public Duration getMaxReadInterval() { return maxReadInterval; }
    public Duration getSessionTimeout() { return sessionTimeout; }
    public Duration getHeartbeatInterval() { return heartbeatInterval; }
    public IsolationLevel getIsolationLevel() { return isolationLevel; }

    public static class Builder {
        private String readerGroupId;
        private PositionResetStrategy autoPositionReset = PositionResetStrategy.LATEST;
        private boolean enableAutoCommit = true;
        private Duration autoCommitInterval = Duration.ofSeconds(5);
        private int maxBatchSize = 500;
        private Duration maxReadInterval = Duration.ofMinutes(5);
        private Duration sessionTimeout = Duration.ofSeconds(45);
        private Duration heartbeatInterval = Duration.ofSeconds(10);
        private IsolationLevel isolationLevel = IsolationLevel.READ_COMMITTED;

        public Builder readerGroupId(String readerGroupId) {
            this.readerGroupId = readerGroupId;
            return this;
        }

        public Builder autoPositionReset(PositionResetStrategy strategy) {
            this.autoPositionReset = strategy;
            return this;
        }

        public Builder enableAutoCommit(boolean enable) {
            this.enableAutoCommit = enable;
            return this;
        }

        public Builder autoCommitInterval(Duration interval) {
            this.autoCommitInterval = interval;
            return this;
        }

        public Builder maxBatchSize(int maxBatchSize) {
            this.maxBatchSize = maxBatchSize;
            return this;
        }

        public Builder maxReadInterval(Duration interval) {
            this.maxReadInterval = interval;
            return this;
        }

        public Builder sessionTimeout(Duration timeout) {
            this.sessionTimeout = timeout;
            return this;
        }

        public Builder heartbeatInterval(Duration interval) {
            this.heartbeatInterval = interval;
            return this;
        }

        public Builder isolationLevel(IsolationLevel level) {
            this.isolationLevel = level;
            return this;
        }

        public ReaderGroupConfig build() {
            if (readerGroupId == null || readerGroupId.isBlank()) {
                throw new IllegalArgumentException("readerGroupId is required");
            }
            return new ReaderGroupConfig(this);
        }
    }
}
