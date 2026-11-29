package dev.flashguard.flashsale.config;

import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "flashsale")
public record FlashSaleProperties(
        String adminToken,
        Duration reservationTtl,
        String kafkaTopic,
        Payment payment,
        Jobs jobs,
        Faults faults,
        Invariants invariants,
        Chaos chaos) {

    public record Payment(Duration latency, double failureRate, Duration reconcileAfter) {}

    /** How long an order may sit in PAYMENT_PENDING / PAID before it counts as stuck. */
    public record Invariants(Duration stuckPaymentAfter, Duration unconfirmedAfter) {}

    /** Runtime chaos endpoints (Phase 3 benchmark). Off unless explicitly enabled. */
    public record Chaos(boolean enabled) {}

    public record Jobs(Duration outboxRelayInterval, Duration expiryInterval, Duration invariantInterval,
                       Duration reconcileInterval) {}

    /**
     * Deliberate defects used to prove the release pipeline: a canary carrying one of these must be rolled
     * back automatically. All off by default; never set in a real deployment.
     *
     * @param skipStockGiveback silent business bug: a declined payment releases stock in Postgres but not in
     *                          the Redis gate, so customers see "sold out" while stock remains (no 5xx, no latency)
     * @param checkoutDelay     latency regression added to every purchase
     * @param checkoutErrorRate fraction of purchases that fail with a 500
     */
    public record Faults(boolean skipStockGiveback, Duration checkoutDelay, double checkoutErrorRate) {}
}
