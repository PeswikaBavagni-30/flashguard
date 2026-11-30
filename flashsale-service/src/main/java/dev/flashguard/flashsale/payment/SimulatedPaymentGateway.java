package dev.flashguard.flashsale.payment;

import dev.flashguard.flashsale.config.FlashSaleProperties;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.stereotype.Component;

/**
 * Stand-in for a real provider (Razorpay/Stripe) with configurable latency and failure rate.
 * Phase 3's chaos experiments change these at runtime to simulate a degrading provider.
 */
@Component
public class SimulatedPaymentGateway implements PaymentGateway {

    private volatile Duration latency;
    private volatile double failureRate;
    /** The provider's own ledger. Shared storage: every instance must get the same answer from lookup(). */
    private final org.springframework.jdbc.core.JdbcTemplate ledger;

    public SimulatedPaymentGateway(FlashSaleProperties props, org.springframework.jdbc.core.JdbcTemplate ledger) {
        this.ledger = ledger;
        this.latency = props.payment().latency();
        this.failureRate = props.payment().failureRate();
    }

    @Override
    public Result charge(UUID orderId, long amountCents, String userId) {
        long ms = latency.toMillis();
        if (ms > 0) {
            try {
                // +/-30% jitter, like a real network
                Thread.sleep((long) (ms * ThreadLocalRandom.current().nextDouble(0.7, 1.3)));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Result.failed("interrupted");
            }
        }
        Result result = ThreadLocalRandom.current().nextDouble() < failureRate
                ? Result.failed("card_declined")
                : Result.ok("pay_" + UUID.randomUUID().toString().replace("-", "").substring(0, 16));
        ledger.update("INSERT INTO simulated_provider_charges (order_id, success, reference) VALUES (?, ?, ?)"
                + " ON CONFLICT (order_id) DO NOTHING", orderId, result.success(), result.reference());
        return result;
    }

    @Override
    public Lookup lookup(UUID orderId) {
        return ledger.query("SELECT success, reference FROM simulated_provider_charges WHERE order_id = ?",
                (rs, i) -> new Lookup(rs.getBoolean("success") ? ChargeStatus.SUCCEEDED : ChargeStatus.FAILED,
                        rs.getString("reference")), orderId)
                .stream().findFirst().orElse(new Lookup(ChargeStatus.NOT_FOUND, null));
    }

    public void configure(Duration latency, double failureRate) {
        this.latency = latency;
        this.failureRate = failureRate;
    }

    public Duration latency() { return latency; }

    public double failureRate() { return failureRate; }
}
