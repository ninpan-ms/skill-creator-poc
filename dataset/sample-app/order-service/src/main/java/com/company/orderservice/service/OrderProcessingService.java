package com.company.orderservice.service;

import com.company.orderservice.model.Order;
import com.company.orderservice.model.OrderEvent;
import com.company.orderservice.model.PaymentEvent;
import com.company.orderservice.producer.OrderEventProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Core business logic for order processing.
 *
 * This service is the central orchestrator: it is called by Kafka consumers when
 * events arrive and it calls the Kafka producer to publish state-change events.
 *
 * In a production system this would interact with a database (JPA repository).
 * Here we use an in-memory ConcurrentHashMap for simplicity, but the Kafka
 * integration patterns are realistic.
 *
 * Idempotency:
 *   Every state transition checks the current status before applying. This
 *   ensures that duplicate Kafka messages (at-least-once delivery) don't
 *   cause incorrect state changes.
 */
@Service
public class OrderProcessingService {

    private static final Logger log = LoggerFactory.getLogger(OrderProcessingService.class);

    private final OrderEventProducer orderEventProducer;

    // In-memory store – replace with JPA repository in production
    private final Map<String, Order> orderStore = new ConcurrentHashMap<>();

    public OrderProcessingService(OrderEventProducer orderEventProducer) {
        this.orderEventProducer = orderEventProducer;
    }

    // -----------------------------------------------------------------------
    // Order creation
    // -----------------------------------------------------------------------

    /**
     * Creates a new order and publishes a CREATED event to Kafka.
     *
     * This is typically called from a REST controller (not included in this
     * sample) when a customer submits an order.
     *
     * @param customerId  the customer placing the order
     * @param items       list of item SKUs
     * @param totalAmount order total
     * @return the created order
     */
    public Order createOrder(String customerId, List<String> items, BigDecimal totalAmount) {
        Order order = Order.builder()
                .id(UUID.randomUUID().toString())
                .customerId(customerId)
                .items(items)
                .totalAmount(totalAmount)
                .status(Order.OrderStatus.PENDING)
                .createdAt(Instant.now())
                .build();

        orderStore.put(order.getId(), order);
        log.info("Order created: id={}, customerId={}, amount={}", order.getId(), customerId, totalAmount);

        // Publish CREATED event so downstream services (payment, inventory) can react
        String correlationId = UUID.randomUUID().toString();
        OrderEvent event = OrderEvent.builder()
                .eventType(OrderEvent.EventType.CREATED)
                .orderId(order.getId())
                .order(order)
                .timestamp(Instant.now())
                .correlationId(correlationId)
                .build();

        orderEventProducer.send(event);

        return order;
    }

    // -----------------------------------------------------------------------
    // Payment event handling
    // -----------------------------------------------------------------------

    /**
     * Handles a payment result from the payment-events topic.
     *
     * Idempotent: ignores the event if the order has already moved past the
     * PENDING state (e.g. duplicate delivery).
     */
    public void handlePaymentResult(PaymentEvent paymentEvent) {
        String orderId = paymentEvent.getOrderId();
        Order order = orderStore.get(orderId);

        if (order == null) {
            log.warn("Received payment event for unknown orderId={}, ignoring", orderId);
            return;
        }

        // Idempotency check – only process if order is still PENDING
        if (order.getStatus() != Order.OrderStatus.PENDING) {
            log.info("Order {} already in status {}, skipping payment event",
                    orderId, order.getStatus());
            return;
        }

        switch (paymentEvent.getStatus()) {
            case COMPLETED:
                order.setStatus(Order.OrderStatus.CONFIRMED);
                log.info("Payment completed for orderId={}, status -> CONFIRMED", orderId);
                publishOrderUpdate(order, OrderEvent.EventType.UPDATED);
                break;

            case FAILED:
                order.setStatus(Order.OrderStatus.PAYMENT_FAILED);
                log.warn("Payment failed for orderId={}, status -> PAYMENT_FAILED", orderId);
                publishOrderUpdate(order, OrderEvent.EventType.CANCELLED);
                break;

            case REFUNDED:
                order.setStatus(Order.OrderStatus.REFUNDED);
                log.info("Payment refunded for orderId={}, status -> REFUNDED", orderId);
                publishOrderUpdate(order, OrderEvent.EventType.UPDATED);
                break;

            default:
                log.warn("Unhandled payment status '{}' for orderId={}", paymentEvent.getStatus(), orderId);
        }

        orderStore.put(orderId, order);
    }

    // -----------------------------------------------------------------------
    // Inventory event handling
    // -----------------------------------------------------------------------

    /**
     * Called when inventory-service confirms full stock reservation.
     */
    public void handleInventoryReserved(String orderId, int reservedQuantity, String warehouseId) {
        Order order = getOrderOrWarn(orderId);
        if (order == null) return;

        if (order.getStatus() != Order.OrderStatus.CONFIRMED) {
            log.info("Order {} not in CONFIRMED status (current={}), skipping inventory reserved",
                    orderId, order.getStatus());
            return;
        }

        order.setStatus(Order.OrderStatus.INVENTORY_RESERVED);
        orderStore.put(orderId, order);
        log.info("Inventory reserved for orderId={}, qty={}, warehouse={}", orderId, reservedQuantity, warehouseId);

        publishOrderUpdate(order, OrderEvent.EventType.UPDATED);
    }

    /**
     * Called when inventory-service reports that required items are unavailable.
     */
    public void handleInventoryUnavailable(String orderId) {
        Order order = getOrderOrWarn(orderId);
        if (order == null) return;

        order.setStatus(Order.OrderStatus.INVENTORY_UNAVAILABLE);
        orderStore.put(orderId, order);
        log.warn("Inventory unavailable for orderId={}, initiating cancellation", orderId);

        publishOrderUpdate(order, OrderEvent.EventType.CANCELLED);
    }

    /**
     * Called when inventory is only partially available.
     * Business rule: we still cancel the order (could also offer partial fulfillment).
     */
    public void handleInventoryPartialReservation(String orderId, int reservedQuantity) {
        Order order = getOrderOrWarn(orderId);
        if (order == null) return;

        log.warn("Partial inventory for orderId={}, only {} items reserved. Cancelling order.",
                orderId, reservedQuantity);

        order.setStatus(Order.OrderStatus.INVENTORY_UNAVAILABLE);
        orderStore.put(orderId, order);

        publishOrderUpdate(order, OrderEvent.EventType.CANCELLED);
    }

    // -----------------------------------------------------------------------
    // Order cancellation
    // -----------------------------------------------------------------------

    /**
     * Explicitly cancel an order (e.g. user-initiated cancellation).
     */
    public void cancelOrder(String orderId) {
        Order order = getOrderOrWarn(orderId);
        if (order == null) return;

        if (order.getStatus() == Order.OrderStatus.SHIPPED) {
            log.warn("Cannot cancel shipped order: orderId={}", orderId);
            throw new IllegalStateException("Cannot cancel an order that has already shipped");
        }

        order.setStatus(Order.OrderStatus.CANCELLED);
        orderStore.put(orderId, order);
        log.info("Order cancelled: orderId={}", orderId);

        publishOrderUpdate(order, OrderEvent.EventType.CANCELLED);
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private void publishOrderUpdate(Order order, OrderEvent.EventType eventType) {
        OrderEvent event = OrderEvent.builder()
                .eventType(eventType)
                .orderId(order.getId())
                .order(order)
                .timestamp(Instant.now())
                .correlationId(UUID.randomUUID().toString())
                .build();

        orderEventProducer.send(event);
    }

    private Order getOrderOrWarn(String orderId) {
        Order order = orderStore.get(orderId);
        if (order == null) {
            log.warn("Order not found: orderId={}", orderId);
        }
        return order;
    }

    /**
     * Retrieve an order by ID (used by REST controllers / tests).
     */
    public Order getOrder(String orderId) {
        return orderStore.get(orderId);
    }
}
