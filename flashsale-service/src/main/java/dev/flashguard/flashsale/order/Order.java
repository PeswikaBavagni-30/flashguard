package dev.flashguard.flashsale.order;

import java.time.Instant;
import java.util.UUID;

public record Order(
        UUID id,
        long saleId,
        String userId,
        int quantity,
        long amountCents,
        OrderStatus status,
        String paymentRef,
        String failureReason,
        Instant createdAt,
        Instant paidAt) {}
