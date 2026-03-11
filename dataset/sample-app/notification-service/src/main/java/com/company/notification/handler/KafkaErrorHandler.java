package com.company.notification.handler;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.stereotype.Component;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * Custom Kafka error handler that enriches failed records with error
 * metadata before publishing them to the dead-letter queue.
 *
 * <p>This handler deals with two categories of failures:
 * <ol>
 *   <li><b>Deserialization errors</b> — the raw bytes could not be
 *       converted to a Java object (poison pill). In this case, the
 *       original raw bytes are forwarded to the DLQ because there is
 *       no deserialized value to work with.</li>
 *   <li><b>Processing errors</b> — the record was deserialized
 *       successfully but business logic threw an exception. The
 *       original record value is preserved along with error metadata.</li>
 * </ol>
 *
 * <p>Error metadata headers added to DLQ records:
 * <ul>
 *   <li>{@code error-class} — fully qualified exception class name</li>
 *   <li>{@code error-message} — exception message</li>
 *   <li>{@code error-stacktrace} — truncated stack trace (max 4KB)</li>
 *   <li>{@code error-timestamp} — ISO-8601 timestamp of the failure</li>
 *   <li>{@code original-topic} — source topic of the failed record</li>
 *   <li>{@code original-partition} — source partition</li>
 *   <li>{@code original-offset} — source offset</li>
 * </ul>
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class KafkaErrorHandler implements CommonErrorHandler {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${notification.topics.dlq:notification-dlq}")
    private String dlqTopic;

    /** Maximum stack trace length stored in the DLQ header (4 KB). */
    private static final int MAX_STACKTRACE_LENGTH = 4096;

    /**
     * Handles errors for single-record listeners.
     *
     * <p>Called by the listener container when a record-level listener
     * method throws an exception. Publishes the failed record to the
     * DLQ with enriched error metadata.
     */
    @Override
    public boolean handleOne(Exception thrownException,
                             ConsumerRecord<?, ?> record,
                             Consumer<?, ?> consumer,
                             MessageListenerContainer container) {

        log.error("Error processing record from topic [{}] partition [{}] offset [{}]: {}",
                record.topic(), record.partition(), record.offset(),
                thrownException.getMessage(), thrownException);

        // Check if this is a deserialization failure — needs special handling
        // because the record value may be null or raw bytes.
        DeserializationException deserializationException =
                extractDeserializationException(thrownException);

        if (deserializationException != null) {
            publishDeserializationFailureToDlq(record, deserializationException);
        } else {
            publishProcessingFailureToDlq(record, thrownException);
        }

        // Return true to indicate the error has been handled and the
        // container should not re-throw.
        return true;
    }

    /**
     * Handles errors for batch listeners.
     *
     * <p>Called when a batch listener method throws an exception.
     * Logs the failure; individual record recovery is handled by
     * the batch error handler configured in the container factory.
     */
    @Override
    public void handleBatch(Exception thrownException,
                            ConsumerRecords<?, ?> data,
                            Consumer<?, ?> consumer,
                            MessageListenerContainer container,
                            Runnable invokeListener) {

        log.error("Error processing batch of {} records: {}",
                data.count(), thrownException.getMessage(), thrownException);

        // Attempt to re-invoke the listener for retry purposes
        try {
            invokeListener.run();
        } catch (Exception retryEx) {
            log.error("Batch retry also failed. Publishing individual records to DLQ.", retryEx);
            data.forEach(record -> publishProcessingFailureToDlq(record, retryEx));
        }
    }

    /**
     * Publishes a record that failed deserialization to the DLQ.
     *
     * <p>Since the value could not be deserialized, we send the raw
     * bytes from the exception payload. This allows operators to
     * inspect the original message and determine why deserialization
     * failed.
     */
    private void publishDeserializationFailureToDlq(ConsumerRecord<?, ?> record,
                                                     DeserializationException ex) {
        log.warn("Deserialization failure for record on topic [{}] partition [{}] " +
                        "offset [{}]. Publishing raw bytes to DLQ.",
                record.topic(), record.partition(), record.offset());

        // Use the raw bytes from the deserialization exception
        byte[] rawPayload = ex.getData();

        ProducerRecord<String, Object> dlqRecord = new ProducerRecord<>(
                dlqTopic,
                null,                               // partition
                record.key() != null ? record.key().toString() : null,  // key
                rawPayload                          // raw bytes as value
        );

        // Preserve original record headers
        record.headers().forEach(header -> dlqRecord.headers().add(header));

        // Add error metadata
        addErrorMetadata(dlqRecord, record, ex);
        dlqRecord.headers().add(new RecordHeader(
                "error-type",
                "DESERIALIZATION".getBytes(StandardCharsets.UTF_8)));

        kafkaTemplate.send(dlqRecord);

        log.info("Deserialization failure published to DLQ [{}]: original topic={}, " +
                        "partition={}, offset={}",
                dlqTopic, record.topic(), record.partition(), record.offset());
    }

    /**
     * Publishes a record that failed business-logic processing to the DLQ.
     *
     * <p>The original deserialized value is preserved so that the record
     * can potentially be reprocessed after the bug is fixed.
     */
    private void publishProcessingFailureToDlq(ConsumerRecord<?, ?> record,
                                                Exception ex) {
        ProducerRecord<String, Object> dlqRecord = new ProducerRecord<>(
                dlqTopic,
                null,
                record.key() != null ? record.key().toString() : null,
                record.value()
        );

        // Preserve original record headers
        record.headers().forEach(header -> dlqRecord.headers().add(header));

        // Add error metadata
        addErrorMetadata(dlqRecord, record, ex);
        dlqRecord.headers().add(new RecordHeader(
                "error-type",
                "PROCESSING".getBytes(StandardCharsets.UTF_8)));

        kafkaTemplate.send(dlqRecord);

        log.info("Processing failure published to DLQ [{}]: original topic={}, " +
                        "partition={}, offset={}",
                dlqTopic, record.topic(), record.partition(), record.offset());
    }

    /**
     * Adds error metadata headers to a DLQ producer record.
     */
    private void addErrorMetadata(ProducerRecord<String, Object> dlqRecord,
                                  ConsumerRecord<?, ?> originalRecord,
                                  Exception ex) {
        dlqRecord.headers().add(new RecordHeader(
                "error-class",
                ex.getClass().getName().getBytes(StandardCharsets.UTF_8)));
        dlqRecord.headers().add(new RecordHeader(
                "error-message",
                safeBytes(ex.getMessage())));
        dlqRecord.headers().add(new RecordHeader(
                "error-stacktrace",
                truncatedStackTrace(ex).getBytes(StandardCharsets.UTF_8)));
        dlqRecord.headers().add(new RecordHeader(
                "error-timestamp",
                Instant.now().toString().getBytes(StandardCharsets.UTF_8)));
        dlqRecord.headers().add(new RecordHeader(
                "original-topic",
                originalRecord.topic().getBytes(StandardCharsets.UTF_8)));
        dlqRecord.headers().add(new RecordHeader(
                "original-partition",
                String.valueOf(originalRecord.partition()).getBytes(StandardCharsets.UTF_8)));
        dlqRecord.headers().add(new RecordHeader(
                "original-offset",
                String.valueOf(originalRecord.offset()).getBytes(StandardCharsets.UTF_8)));
    }

    /**
     * Extracts a {@link DeserializationException} from the exception chain,
     * if present. Returns {@code null} if the root cause is not a
     * deserialization failure.
     */
    private DeserializationException extractDeserializationException(Exception ex) {
        Throwable current = ex;
        while (current != null) {
            if (current instanceof DeserializationException de) {
                return de;
            }
            current = current.getCause();
        }
        return null;
    }

    /**
     * Produces a truncated stack trace string suitable for storage in
     * a Kafka header. Kafka headers have no hard size limit, but keeping
     * them small avoids excessive memory pressure on DLQ consumers.
     */
    private String truncatedStackTrace(Exception ex) {
        StringWriter sw = new StringWriter();
        ex.printStackTrace(new PrintWriter(sw));
        String full = sw.toString();
        if (full.length() > MAX_STACKTRACE_LENGTH) {
            return full.substring(0, MAX_STACKTRACE_LENGTH) + "...[truncated]";
        }
        return full;
    }

    /**
     * Safely converts a nullable string to UTF-8 bytes.
     */
    private byte[] safeBytes(String value) {
        return value != null
                ? value.getBytes(StandardCharsets.UTF_8)
                : "null".getBytes(StandardCharsets.UTF_8);
    }
}
