package com.internal.mykafka.spring;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Batch listener annotation for processing multiple messages at once.
 *
 * Unlike @MyKafkaListener which receives one StreamMessage at a time,
 * @MyKafkaBatchListener receives a MessageBatch.
 *
 * Usage:
 * <pre>{@code
 *   @MyKafkaBatchListener(streams = "order-events", readerGroup = "batch-processor-group")
 *   public void handleBatch(MessageBatch<String, OrderEvent> batch) {
 *       for (StreamMessage<String, OrderEvent> msg : batch) {
 *           // process
 *       }
 *   }
 * }</pre>
 */
@Target({ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
public @interface MyKafkaBatchListener {

    String[] streams();
    String readerGroup();
    String streamPattern() default "";
    int concurrency() default 1;
    int maxBatchSize() default 500;
    String errorHandler() default "";
    String containerFactory() default "myKafkaBatchReaderContainerFactory";
}
