package com.internal.mykafka.spring;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Spring Boot configuration properties for MyKafka.
 * Mapped from application.yml under the "mykafka" prefix.
 *
 * Example application.yml:
 * <pre>
 * mykafka:
 *   cluster-nodes: mykafka-prod-01:9100,mykafka-prod-02:9100
 *   auth:
 *     service-account-name: order-service
 *     auth-service-url: https://auth.internal.company.com
 *   publisher:
 *     compression-type: lz4
 *     batch-size: 16384
 *     linger-ms: 5
 *     retries: 3
 *   reader:
 *     auto-position-reset: earliest
 *     enable-auto-commit: false
 *     max-batch-size: 500
 *     session-timeout-ms: 45000
 *   schema:
 *     registry-url: https://schema.internal.company.com
 *     strict-mode: true
 *   tls:
 *     enabled: true
 *     cert-path: /etc/certs/mykafka-client.pem
 * </pre>
 *
 * Equivalent Kafka properties mapping:
 * - spring.kafka.bootstrap-servers → mykafka.cluster-nodes
 * - spring.kafka.producer.* → mykafka.publisher.*
 * - spring.kafka.consumer.* → mykafka.reader.*
 * - spring.kafka.properties.sasl.* → mykafka.auth.*
 */
@ConfigurationProperties(prefix = "mykafka")
public class MyKafkaProperties {

    private String clusterNodes;
    private Auth auth = new Auth();
    private Publisher publisher = new Publisher();
    private Reader reader = new Reader();
    private Schema schema = new Schema();
    private Tls tls = new Tls();

    // Getters and Setters
    public String getClusterNodes() { return clusterNodes; }
    public void setClusterNodes(String clusterNodes) { this.clusterNodes = clusterNodes; }
    public Auth getAuth() { return auth; }
    public void setAuth(Auth auth) { this.auth = auth; }
    public Publisher getPublisher() { return publisher; }
    public void setPublisher(Publisher publisher) { this.publisher = publisher; }
    public Reader getReader() { return reader; }
    public void setReader(Reader reader) { this.reader = reader; }
    public Schema getSchema() { return schema; }
    public void setSchema(Schema schema) { this.schema = schema; }
    public Tls getTls() { return tls; }
    public void setTls(Tls tls) { this.tls = tls; }

    public static class Auth {
        private String serviceAccountName;
        private String authServiceUrl = "https://auth.internal.company.com";

        public String getServiceAccountName() { return serviceAccountName; }
        public void setServiceAccountName(String name) { this.serviceAccountName = name; }
        public String getAuthServiceUrl() { return authServiceUrl; }
        public void setAuthServiceUrl(String url) { this.authServiceUrl = url; }
    }

    public static class Publisher {
        private String compressionType = "none";
        private int batchSize = 16384;
        private int lingerMs = 5;
        private int retries = 3;
        private int bufferMemoryBytes = 33554432;

        public String getCompressionType() { return compressionType; }
        public void setCompressionType(String type) { this.compressionType = type; }
        public int getBatchSize() { return batchSize; }
        public void setBatchSize(int size) { this.batchSize = size; }
        public int getLingerMs() { return lingerMs; }
        public void setLingerMs(int ms) { this.lingerMs = ms; }
        public int getRetries() { return retries; }
        public void setRetries(int retries) { this.retries = retries; }
        public int getBufferMemoryBytes() { return bufferMemoryBytes; }
        public void setBufferMemoryBytes(int bytes) { this.bufferMemoryBytes = bytes; }
    }

    public static class Reader {
        private String autoPositionReset = "latest";
        private boolean enableAutoCommit = true;
        private int autoCommitIntervalMs = 5000;
        private int maxBatchSize = 500;
        private int sessionTimeoutMs = 45000;
        private int heartbeatIntervalMs = 10000;

        public String getAutoPositionReset() { return autoPositionReset; }
        public void setAutoPositionReset(String reset) { this.autoPositionReset = reset; }
        public boolean isEnableAutoCommit() { return enableAutoCommit; }
        public void setEnableAutoCommit(boolean enable) { this.enableAutoCommit = enable; }
        public int getAutoCommitIntervalMs() { return autoCommitIntervalMs; }
        public void setAutoCommitIntervalMs(int ms) { this.autoCommitIntervalMs = ms; }
        public int getMaxBatchSize() { return maxBatchSize; }
        public void setMaxBatchSize(int size) { this.maxBatchSize = size; }
        public int getSessionTimeoutMs() { return sessionTimeoutMs; }
        public void setSessionTimeoutMs(int ms) { this.sessionTimeoutMs = ms; }
        public int getHeartbeatIntervalMs() { return heartbeatIntervalMs; }
        public void setHeartbeatIntervalMs(int ms) { this.heartbeatIntervalMs = ms; }
    }

    public static class Schema {
        private String registryUrl;
        private boolean strictMode = true;

        public String getRegistryUrl() { return registryUrl; }
        public void setRegistryUrl(String url) { this.registryUrl = url; }
        public boolean isStrictMode() { return strictMode; }
        public void setStrictMode(boolean strict) { this.strictMode = strict; }
    }

    public static class Tls {
        private boolean enabled = true;
        private String certPath;

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getCertPath() { return certPath; }
        public void setCertPath(String path) { this.certPath = path; }
    }
}
