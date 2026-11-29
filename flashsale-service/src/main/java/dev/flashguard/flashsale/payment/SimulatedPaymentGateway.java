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
    /** the simulated provider's own record of completed charges (lost on restart, like an in-flight call) */
    private final java.util.Map<UUID, Result> charges = new java.util.concurrent.ConcurrentHashMap<>();

    public SimulatedPaymentGateway(FlashSaleProperties props) {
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
        charges.put(orderId, result);
        return result;
    }

    @Override
    public Lookup lookup(UUID orderId) {
        Result r = charges.get(orderId);
        if (r == null) return new Lookup(ChargeStatus.NOT_FOUND, null);
        return r.success() ? new Lookup(ChargeStatus.SUCCEEDED, r.reference()) : new Lookup(ChargeStatus.FAILED, null);
    }

    public void configure(Duration latency, double failureRate) {
        this.latency = latency;
        this.failureRate = failureRate;
    }

    public Duration latency() { return latency; }

    public double failureRate() { return failureRate; }
}
