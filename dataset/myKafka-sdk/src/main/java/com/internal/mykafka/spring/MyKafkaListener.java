package com.internal.mykafka.spring;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation for MyKafka message listener methods.
 * This is the equivalent of Spring Kafka's @KafkaListener.
 *
 * Usage:
 * <pre>{@code
 *   @MyKafkaListener(streams = "order-events", readerGroup = "order-processor-group")
 *   public void handleOrderEvent(StreamMessage<String, OrderEvent> message) {
 *       // process message
 *   }
 * }</pre>
 *
 * Key differences from @KafkaListener:
 * - "topics" parameter → "streams"
 * - "groupId" parameter → "readerGroup"
 * - "topicPattern" parameter → "streamPattern"
 * - Received object is StreamMessage, not ConsumerRecord
 * - Acknowledgment is via MyKafkaAcknowledgment, not Kafka's Acknowledgment
 *
 * Configuration:
 * - Auto position reset: via readerGroup config or autoPositionReset parameter
 * - Concurrency: via concurrency parameter (number of reader threads)
 * - Error handling: via errorHandler parameter (bean name)
 *
 * NOTE: Unlike @KafkaListener, @MyKafkaListener does NOT support batch mode
 * via the "batch" parameter. For batch processing, use @MyKafkaBatchListener instead.
 */
@Target({ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
public @interface MyKafkaListener {

    /**
     * Stream names to listen to (equivalent to @KafkaListener.topics)
     */
    String[] streams();

    /**
     * Reader group ID (equivalent to @KafkaListener.groupId)
     */
    String readerGroup();

    /**
     * Stream name pattern for regex-based subscription
     * (equivalent to @KafkaListener.topicPattern)
     */
    String streamPattern() default "";

    /**
     * Number of concurrent reader threads
     */
    int concurrency() default 1;

    /**
     * Auto position reset strategy. Overrides reader group config.
     */
    String autoPositionReset() default "";

    /**
     * Error handler bean name
     */
    String errorHandler() default "";

    /**
     * Bean name of the MyKafkaReaderContainerFactory to use.
     * Defaults to "myKafkaReaderContainerFactory".
     */
    String containerFactory() default "myKafkaReaderContainerFactory";
}
