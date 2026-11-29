package dev.flashguard.flashsale.sale;

import java.time.Instant;

public record Sale(
        long id,
        long productId,
        String sku,
        String productName,
        long priceCents,
        int totalStock,
        int perUserLimit,
        Instant startsAt,
        Instant endsAt) {

    public boolean isActive(Instant now) {
        return !now.isBefore(startsAt) && now.isBefore(endsAt);
    }
}
