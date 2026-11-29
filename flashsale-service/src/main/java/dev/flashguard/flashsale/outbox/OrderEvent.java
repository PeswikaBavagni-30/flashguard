package dev.flashguard.flashsale.outbox;

import java.time.Instant;
import java.util.UUID;

/** Payload published to Kafka for every order state change. */
public record OrderEvent(
        UUID eventId,
        String type,          // OrderReserved | OrderPaid | OrderPaymentFailed | OrderExpired
        UUID orderId,
        long saleId,
        String userId,
        int quantity,
        long amountCents,
        Instant occurredAt) {}
