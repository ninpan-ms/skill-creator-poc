package com.internal.mykafka.spring;

import com.internal.mykafka.MyKafkaPublisher;
import com.internal.mykafka.PublishResult;
import com.internal.mykafka.MessageHeaders;

import java.util.concurrent.CompletableFuture;

/**
 * Spring-friendly wrapper around MyKafkaPublisher.
 * Equivalent to Spring Kafka's KafkaTemplate.
 *
 * Auto-configured by mykafka-spring-boot-starter when mykafka.* properties
 * are present in application.yml.
 *
 * Usage:
 * <pre>{@code
 *   @Autowired
 *   private MyKafkaTemplate<String, OrderEvent> myKafkaTemplate;
 *
 *   public void publishOrder(OrderEvent event) {
 *       myKafkaTemplate.send("order-events", event.getOrderId(), event)
 *           .thenAccept(result -> log.info("Published to position: {}", result.getPosition()))
 *           .exceptionally(ex -> {
 *               log.error("Failed to publish", ex);
 *               return null;
 *           });
 *   }
 * }</pre>
 *
 * Key differences from KafkaTemplate:
 * - send() returns CompletableFuture<PublishResult> (not ListenableFuture<SendResult>)
 * - No need for ProducerRecord wrapper - use method parameters directly
 * - Headers use MyKafka's MessageHeaders (String values, not byte[])
 * - Topic → Stream naming
 */
public class MyKafkaTemplate<K, V> {

    private final MyKafkaPublisher<K, V> publisher;

    public MyKafkaTemplate(MyKafkaPublisher<K, V> publisher) {
        this.publisher = publisher;
    }

    /**
     * Send a message to a stream.
     */
    public CompletableFuture<PublishResult> send(String streamName, K key, V value) {
        return publisher.send(streamName, key, value);
    }

    /**
     * Send a message with headers.
     */
    public CompletableFuture<PublishResult> send(String streamName, K key, V value, MessageHeaders headers) {
        return publisher.send(streamName, key, value, headers);
    }

    /**
     * Get the underlying publisher for advanced operations.
     */
    public MyKafkaPublisher<K, V> getPublisher() {
        return publisher;
    }
}
