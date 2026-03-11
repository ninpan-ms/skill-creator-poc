package com.company.orderservice.consumer;

import com.company.orderservice.service.OrderProcessingService;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Consumes inventory reservation results from the "inventory-events" Kafka topic.
 *
 * The inventory-service publishes events after attempting to reserve stock for an
 * order. This consumer receives those results and updates the order accordingly:
 *
 *   status=RESERVED     -> mark order INVENTORY_RESERVED, proceed to shipping
 *   status=UNAVAILABLE  -> mark order INVENTORY_UNAVAILABLE, initiate refund
 *
 * This consumer uses a different consumer group ("order-service-inventory-group")
 * than the payment consumer, so both can scale and be deployed independently.
 *
 * Note: The inventory-service publishes raw JSON strings (not typed objects), so
 * we deserialize manually with ObjectMapper. This is a common pattern when you
 * don't share model jars across services.
 */
@Component
public class InventoryEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryEventConsumer.class);

    private final OrderProcessingService orderProcessingService;
    private final ObjectMapper objectMapper;

    public InventoryEventConsumer(OrderProcessingService orderProcessingService,
                                  ObjectMapper objectMapper) {
        this.orderProcessingService = orderProcessingService;
        this.objectMapper = objectMapper;
    }

    /**
     * Kafka listener for inventory events.
     *
     * Uses the inventoryKafkaListenerContainerFactory defined in KafkaConfig,
     * which is configured with String deserialization and MANUAL ack mode.
     */
    @KafkaListener(
            topics = "inventory-events",
            groupId = "order-service-inventory-group",
            containerFactory = "inventoryKafkaListenerContainerFactory"
    )
    public void onInventoryEvent(
            @Payload String message,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            Acknowledgment acknowledgment) {

        log.info("Received inventory event: topic={}, partition={}, offset={}", topic, partition, offset);
        log.debug("Inventory event payload: {}", message);

        try {
            JsonNode eventNode = objectMapper.readTree(message);

            String orderId = eventNode.get("orderId").asText();
            String status = eventNode.get("status").asText();
            int reservedQuantity = eventNode.has("reservedQuantity")
                    ? eventNode.get("reservedQuantity").asInt()
                    : 0;
            String warehouseId = eventNode.has("warehouseId")
                    ? eventNode.get("warehouseId").asText()
                    : "unknown";

            log.info("Processing inventory event: orderId={}, status={}, reservedQty={}, warehouse={}",
                    orderId, status, reservedQuantity, warehouseId);

            switch (status) {
                case "RESERVED":
                    orderProcessingService.handleInventoryReserved(orderId, reservedQuantity, warehouseId);
                    break;
                case "UNAVAILABLE":
                    orderProcessingService.handleInventoryUnavailable(orderId);
                    break;
                case "PARTIALLY_RESERVED":
                    log.warn("Partial inventory reservation for orderId={}, reserved={} items",
                            orderId, reservedQuantity);
                    orderProcessingService.handleInventoryPartialReservation(orderId, reservedQuantity);
                    break;
                default:
                    log.warn("Unknown inventory event status '{}' for orderId={}, skipping", status, orderId);
            }

            // Acknowledge only after successful processing
            acknowledgment.acknowledge();

        } catch (JsonProcessingException e) {
            log.error("Failed to parse inventory event JSON: {}", message, e);
            // Acknowledge bad messages to avoid blocking the consumer.
            // In production, we would route these to a dead-letter topic.
            acknowledgment.acknowledge();
        } catch (Exception e) {
            log.error("Error processing inventory event: {}", e.getMessage(), e);
            // Don't acknowledge – let the error handler retry
            throw new RuntimeException("Failed to process inventory event", e);
        }
    }
}
