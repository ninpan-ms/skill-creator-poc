package com.internal.mykafka.spring;

/**
 * Acknowledgment interface for manual commit in listener methods.
 * Equivalent to Spring Kafka's Acknowledgment.
 *
 * Usage:
 * <pre>{@code
 *   @MyKafkaListener(streams = "order-events", readerGroup = "order-group")
 *   public void handle(StreamMessage<String, OrderEvent> message, MyKafkaAcknowledgment ack) {
 *       try {
 *           processMessage(message);
 *           ack.acknowledge();
 *       } catch (Exception e) {
 *           ack.negativeAcknowledge(Duration.ofSeconds(10)); // retry after 10s
 *       }
 *   }
 * }</pre>
 *
 * IMPORTANT difference from Kafka: MyKafka supports negativeAcknowledge()
 * which tells the reader to re-deliver the message after a delay.
 * This is not available in standard Kafka.
 */
public interface MyKafkaAcknowledgment {

    /**
     * Acknowledge the message (commit position).
     */
    void acknowledge();

    /**
     * Negative acknowledge - message will be re-delivered after the specified delay.
     * This is a MyKafka-specific feature not available in Apache Kafka.
     *
     * @param retryDelay delay before re-delivery
     */
    void negativeAcknowledge(java.time.Duration retryDelay);
}
