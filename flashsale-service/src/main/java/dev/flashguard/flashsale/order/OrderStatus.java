package dev.flashguard.flashsale.order;

import java.util.List;

public enum OrderStatus {
    RESERVED,         // stock held, waiting for payment
    PAYMENT_PENDING,  // payment provider call in flight
    PAID,             // money captured, stock sold
    CONFIRMED,        // customer confirmation sent (by the Kafka consumer)
    PAYMENT_FAILED,   // stock released
    EXPIRED;          // not paid in time, stock released

    /** Statuses that hold stock in inventory.reserved */
    public static final List<String> HOLDING = List.of("RESERVED", "PAYMENT_PENDING");
    /** Statuses whose stock counts as inventory.sold */
    public static final List<String> SOLD = List.of("PAID", "CONFIRMED");
}
