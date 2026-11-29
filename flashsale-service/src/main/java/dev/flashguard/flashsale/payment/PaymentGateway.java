package dev.flashguard.flashsale.payment;

import java.util.UUID;

/** External payment provider. Called OUTSIDE database transactions: no row locks held during network I/O. */
public interface PaymentGateway {

    record Result(boolean success, String reference, String failureReason) {
        public static Result ok(String ref) { return new Result(true, ref, null); }
        public static Result failed(String reason) { return new Result(false, null, reason); }
    }

    Result charge(UUID orderId, long amountCents, String userId);
}
