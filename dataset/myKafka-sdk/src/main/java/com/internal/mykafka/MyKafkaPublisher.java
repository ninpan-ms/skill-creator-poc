package com.internal.mykafka;

import com.internal.mykafka.auth.TokenProvider;
import com.internal.mykafka.config.StreamConfig;
import com.internal.mykafka.schema.SchemaValidator;
import com.internal.mykafka.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * MyKafkaPublisher is the main entry point for sending messages to MyKafka streams.
 *
 * Unlike Apache Kafka's KafkaProducer, MyKafkaPublisher uses a "stream" model
 * where messages are published to named streams (equivalent to Kafka topics).
 *
 * Usage:
 * <pre>{@code
 *   StreamConfig config = StreamConfig.builder()
 *       .clusterNodes("mykafka-prod-01:9100,mykafka-prod-02:9100")
 *       .tokenProvider(TokenProvider.fromServiceAccount("my-service"))
 *       .build();
 *
 *   MyKafkaPublisher<String, OrderEvent> publisher = new MyKafkaPublisher<>(
 *       config,
 *       Serializer.STRING,
 *       Serializer.json(OrderEvent.class)
 *   );
 *
 *   PublishResult result = publisher.send("order-events", "order-123", orderEvent).get();
 * }</pre>
 *
 * IMPORTANT: MyKafkaPublisher instances are thread-safe and should be reused.
 * Creating a new instance per message is an anti-pattern that will degrade performance.
 *
 * @param <K> the type of keys
 * @param <V> the type of values
 */
public class MyKafkaPublisher<K, V> implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(MyKafkaPublisher.class);

    private final StreamConfig config;
    private final Serializer<K> keySerializer;
    private final Serializer<V> valueSerializer;
    private final TokenProvider tokenProvider;
    private final SchemaValidator schemaValidator;
    private final Map<String, StreamMetadata> streamCache = new ConcurrentHashMap<>();

    private volatile boolean closed = false;

    public MyKafkaPublisher(StreamConfig config, Serializer<K> keySerializer, Serializer<V> valueSerializer) {
        this.config = Objects.requireNonNull(config, "StreamConfig must not be null");
        this.keySerializer = Objects.requireNonNull(keySerializer, "Key serializer must not be null");
        this.valueSerializer = Objects.requireNonNull(valueSerializer, "Value serializer must not be null");
        this.tokenProvider = config.getTokenProvider();
        this.schemaValidator = config.getSchemaValidation() != null
                ? new SchemaValidator(config.getSchemaValidation())
                : null;

        log.info("MyKafkaPublisher initialized for cluster: {}", config.getClusterNodes());
    }

    /**
     * Send a message to a stream.
     *
     * @param streamName the target stream name (equivalent to Kafka topic)
     * @param key        the message key used for partitioning
     * @param value      the message payload
     * @return a CompletableFuture containing the PublishResult
     */
    public CompletableFuture<PublishResult> send(String streamName, K key, V value) {
        return send(streamName, key, value, null);
    }

    /**
     * Send a message to a stream with custom headers.
     *
     * @param streamName the target stream name
     * @param key        the message key
     * @param value      the message payload
     * @param headers    optional headers (can be null)
     * @return a CompletableFuture containing the PublishResult
     */
    public CompletableFuture<PublishResult> send(String streamName, K key, V value, MessageHeaders headers) {
        ensureOpen();

        if (schemaValidator != null) {
            schemaValidator.validate(streamName, value);
        }

        byte[] serializedKey = keySerializer.serialize(key);
        byte[] serializedValue = valueSerializer.serialize(value);

        MessageEnvelope envelope = MessageEnvelope.builder()
                .streamName(streamName)
                .key(serializedKey)
                .payload(serializedValue)
                .headers(headers != null ? headers : MessageHeaders.empty())
                .timestamp(System.currentTimeMillis())
                .authToken(tokenProvider.getToken())
                .build();

        return doSend(envelope);
    }

    /**
     * Send a message to a specific partition of a stream.
     * NOTE: Direct partition assignment is discouraged. Use key-based routing instead.
     *
     * @param streamName the target stream
     * @param partition  the target partition index
     * @param key        the message key
     * @param value      the message payload
     * @return a CompletableFuture containing the PublishResult
     */
    public CompletableFuture<PublishResult> sendToPartition(String streamName, int partition, K key, V value) {
        ensureOpen();
        // partition assignment logic
        throw new UnsupportedOperationException("Direct partition send - implementation omitted in SDK source");
    }

    /**
     * Flush any buffered messages. Blocks until all pending messages are sent
     * or the timeout expires.
     *
     * @param timeout maximum time to wait
     */
    public void flush(Duration timeout) {
        ensureOpen();
        log.debug("Flushing publisher buffer with timeout: {}", timeout);
        // flush implementation
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            log.info("Closing MyKafkaPublisher");
            flush(Duration.ofSeconds(30));
        }
    }

    private CompletableFuture<PublishResult> doSend(MessageEnvelope envelope) {
        // Internal send implementation
        throw new UnsupportedOperationException("Internal implementation omitted");
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("Publisher has been closed");
        }
    }
}
