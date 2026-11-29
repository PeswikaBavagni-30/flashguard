package dev.flashguard.flashsale.invariant;

import java.time.Instant;
import java.util.List;

/**
 * Business view of one sale: what the counters say vs. what the orders say.
 * Phase 3's incident agent reads these violations as its primary evidence.
 */
public record BusinessHealthReport(
        long saleId,
        Instant checkedAt,
        int total,
        int available,
        int reservedCounter,
        int soldCounter,
        int unitsHeldByOrders,
        int unitsSoldByOrders,
        int oversoldUnits,
        int inventoryMismatchUnits,
        int stuckPaymentPending,
        int paidAwaitingConfirmation,
        Integer redisStock,
        Integer redisDrift,
        List<String> violations) {

    public boolean healthy() { return violations.isEmpty(); }
}
