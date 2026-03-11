package com.internal.mykafka.config;

import com.internal.mykafka.auth.TokenProvider;
import com.internal.mykafka.schema.SchemaValidationConfig;

import java.time.Duration;
import java.util.Objects;

/**
 * Configuration for connecting to a MyKafka cluster.
 *
 * This replaces Kafka's ProducerConfig / ConsumerConfig properties-based approach
 * with a typed builder pattern.
 *
 * Required settings:
 * - clusterNodes: comma-separated list of cluster nodes (format: host:port)
 * - tokenProvider: authentication token provider
 *
 * Example:
 * <pre>{@code
 *   StreamConfig config = StreamConfig.builder()
 *       .clusterNodes("mykafka-prod-01:9100,mykafka-prod-02:9100")
 *       .tokenProvider(TokenProvider.fromServiceAccount("order-service"))
 *       .connectionTimeout(Duration.ofSeconds(10))
 *       .maxRetries(5)
 *       .compressionType(CompressionType.LZ4)
 *       .schemaValidation(SchemaValidationConfig.fromRegistry("https://schema.internal.company.com"))
 *       .build();
 * }</pre>
 *
 * NOTE: MyKafka uses port 9100 by default (not 9092 like Apache Kafka).
 */
public class StreamConfig {

    private final String clusterNodes;
    private final TokenProvider tokenProvider;
    private final Duration connectionTimeout;
    private final Duration requestTimeout;
    private final int maxRetries;
    private final Duration retryBackoff;
    private final CompressionType compressionType;
    private final int batchSize;
    private final Duration lingerTime;
    private final long bufferMemoryBytes;
    private final SchemaValidationConfig schemaValidation;
    private final boolean enableMetrics;
    private final String metricsPrefix;
    private final boolean enableTls;
    private final String tlsCertPath;

    private StreamConfig(Builder builder) {
        this.clusterNodes = Objects.requireNonNull(builder.clusterNodes, "clusterNodes is required");
        this.tokenProvider = Objects.requireNonNull(builder.tokenProvider, "tokenProvider is required");
        this.connectionTimeout = builder.connectionTimeout;
        this.requestTimeout = builder.requestTimeout;
        this.maxRetries = builder.maxRetries;
        this.retryBackoff = builder.retryBackoff;
        this.compressionType = builder.compressionType;
        this.batchSize = builder.batchSize;
        this.lingerTime = builder.lingerTime;
        this.bufferMemoryBytes = builder.bufferMemoryBytes;
        this.schemaValidation = builder.schemaValidation;
        this.enableMetrics = builder.enableMetrics;
        this.metricsPrefix = builder.metricsPrefix;
        this.enableTls = builder.enableTls;
        this.tlsCertPath = builder.tlsCertPath;
    }

    public static Builder builder() {
        return new Builder();
    }

    // Getters
    public String getClusterNodes() { return clusterNodes; }
    public TokenProvider getTokenProvider() { return tokenProvider; }
    public Duration getConnectionTimeout() { return connectionTimeout; }
    public Duration getRequestTimeout() { return requestTimeout; }
    public int getMaxRetries() { return maxRetries; }
    public Duration getRetryBackoff() { return retryBackoff; }
    public CompressionType getCompressionType() { return compressionType; }
    public int getBatchSize() { return batchSize; }
    public Duration getLingerTime() { return lingerTime; }
    public long getBufferMemoryBytes() { return bufferMemoryBytes; }
    public SchemaValidationConfig getSchemaValidation() { return schemaValidation; }
    public boolean isEnableMetrics() { return enableMetrics; }
    public String getMetricsPrefix() { return metricsPrefix; }
    public boolean isEnableTls() { return enableTls; }
    public String getTlsCertPath() { return tlsCertPath; }

    public static class Builder {
        private String clusterNodes;
        private TokenProvider tokenProvider;
        private Duration connectionTimeout = Duration.ofSeconds(30);
        private Duration requestTimeout = Duration.ofSeconds(60);
        private int maxRetries = 3;
        private Duration retryBackoff = Duration.ofMillis(200);
        private CompressionType compressionType = CompressionType.NONE;
        private int batchSize = 16384;
        private Duration lingerTime = Duration.ofMillis(5);
        private long bufferMemoryBytes = 33554432L; // 32MB
        private SchemaValidationConfig schemaValidation;
        private boolean enableMetrics = true;
        private String metricsPrefix = "mykafka";
        private boolean enableTls = true;
        private String tlsCertPath;

        public Builder clusterNodes(String clusterNodes) {
            this.clusterNodes = clusterNodes;
            return this;
        }

        public Builder tokenProvider(TokenProvider tokenProvider) {
            this.tokenProvider = tokenProvider;
            return this;
        }

        public Builder connectionTimeout(Duration connectionTimeout) {
            this.connectionTimeout = connectionTimeout;
            return this;
        }

        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
            return this;
        }

        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        public Builder retryBackoff(Duration retryBackoff) {
            this.retryBackoff = retryBackoff;
            return this;
        }

        public Builder compressionType(CompressionType compressionType) {
            this.compressionType = compressionType;
            return this;
        }

        public Builder batchSize(int batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder lingerTime(Duration lingerTime) {
            this.lingerTime = lingerTime;
            return this;
        }

        public Builder bufferMemoryBytes(long bufferMemoryBytes) {
            this.bufferMemoryBytes = bufferMemoryBytes;
            return this;
        }

        public Builder schemaValidation(SchemaValidationConfig schemaValidation) {
            this.schemaValidation = schemaValidation;
            return this;
        }

        public Builder enableMetrics(boolean enableMetrics) {
            this.enableMetrics = enableMetrics;
            return this;
        }

        public Builder metricsPrefix(String metricsPrefix) {
            this.metricsPrefix = metricsPrefix;
            return this;
        }

        public Builder enableTls(boolean enableTls) {
            this.enableTls = enableTls;
            return this;
        }

        public Builder tlsCertPath(String tlsCertPath) {
            this.tlsCertPath = tlsCertPath;
            return this;
        }

        public StreamConfig build() {
            return new StreamConfig(this);
        }
    }
}
