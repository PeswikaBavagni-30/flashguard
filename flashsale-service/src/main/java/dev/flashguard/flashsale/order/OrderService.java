package dev.flashguard.flashsale.order;

import dev.flashguard.flashsale.api.ApiException;
import dev.flashguard.flashsale.config.FlashSaleProperties;
import dev.flashguard.flashsale.outbox.OutboxRepository;
import dev.flashguard.flashsale.payment.PaymentGateway;
import dev.flashguard.flashsale.sale.Inventory;
import dev.flashguard.flashsale.sale.Sale;
import dev.flashguard.flashsale.sale.SaleRepository;
import dev.flashguard.flashsale.sale.StockGate;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class OrderService {

    private static final Logger log = LoggerFactory.getLogger(OrderService.class);
    private static final int MAX_KEY_LENGTH = 100;

    public record PurchaseResult(Order order, boolean replayed) {}

    /** Result of the database step; codes instead of exceptions so compensation stays explicit. */
    private record Attempt(Order order, boolean created, String rejection) {
        static Attempt created(Order o) { return new Attempt(o, true, null); }
        static Attempt existing(Order o) { return new Attempt(o, false, null); }
        static Attempt rejected(String code) { return new Attempt(null, false, code); }
    }

    private final SaleRepository sales;
    private final OrderRepository orders;
    private final OutboxRepository outbox;
    private final StockGate gate;
    private final PaymentGateway payments;
    private final TransactionTemplate tx;
    private final FlashSaleProperties props;
    private final MeterRegistry registry;
    private final Timer purchaseTimer;
    private final Timer paymentTimer;
    private final Counter expiredCounter;
    /** Fewer than the smallest configured connection pool (20), so a stampede can never take every connection. */
    private final java.util.concurrent.Semaphore dbSlots = new java.util.concurrent.Semaphore(16);

    public OrderService(SaleRepository sales, OrderRepository orders, OutboxRepository outbox, StockGate gate,
                        PaymentGateway payments, TransactionTemplate tx, FlashSaleProperties props, MeterRegistry registry) {
        this.sales = sales;
        this.orders = orders;
        this.outbox = outbox;
        this.gate = gate;
        this.payments = payments;
        this.tx = tx;
        this.props = props;
        this.registry = registry;
        this.purchaseTimer = Timer.builder("flashsale_purchase_seconds").publishPercentileHistogram().register(registry);
        this.paymentTimer = Timer.builder("flashsale_payment_provider_seconds").publishPercentileHistogram().register(registry);
        this.expiredCounter = Counter.builder("flashsale_orders_expired_total").register(registry);
    }

    private void count(String metric, String outcome) {
        registry.counter(metric, "outcome", outcome).increment();
    }

    // ------------------------------------------------------------------ purchase

    public PurchaseResult purchase(long saleId, String userId, int quantity, String idempotencyKey) {
        return purchaseTimer.record(() -> doPurchase(saleId, userId, quantity, idempotencyKey));
    }

    private PurchaseResult doPurchase(long saleId, String userId, int quantity, String idempotencyKey) {
        injectCheckoutFaults();
        if (userId == null || userId.isBlank() || userId.length() > MAX_KEY_LENGTH) {
            throw new IllegalArgumentException("X-User-Id header is required (max 100 characters)");
        }
        if (idempotencyKey == null || idempotencyKey.isBlank() || idempotencyKey.length() > MAX_KEY_LENGTH) {
            throw new IllegalArgumentException("Idempotency-Key header is required (max 100 characters)");
        }
        if (quantity < 1) throw new IllegalArgumentException("quantity must be at least 1");

        // Hot path: until the Redis gate says yes, a request touches no database connection. During a
        // stampede most requests are "sold out", and a DB lookup each would exhaust the connection pool.

        // A retry of a request we already handled returns the original order (marker in Redis)
        var known = gate.knownOrder(userId, idempotencyKey).flatMap(orders::find);
        if (known.isPresent()) {
            count("flashsale_purchase_total", "replayed");
            return new PurchaseResult(known.get(), true);
        }

        Sale sale = cachedSale(saleId);
        if (!sale.isActive(Instant.now())) {
            count("flashsale_purchase_total", "not_active");
            throw ApiException.conflict("SALE_NOT_ACTIVE", "This sale is not running right now");
        }
        if (quantity > sale.perUserLimit()) {
            count("flashsale_purchase_total", "limit_reached");
            throw ApiException.conflict("LIMIT_REACHED", "You can buy at most " + sale.perUserLimit() + " in this sale");
        }

        StockGate.Decision decision = gate.tryTake(saleId, userId, quantity, sale.perUserLimit());
        if (decision == StockGate.Decision.NOT_LOADED) {
            sales.inventory(saleId).ifPresent(inv -> gate.loadIfAbsent(saleId, inv.available()));
            decision = gate.tryTake(saleId, userId, quantity, sale.perUserLimit());
        }
        switch (decision) {
            case SOLD_OUT -> {
                count("flashsale_purchase_total", "sold_out");
                throw ApiException.conflict("SOLD_OUT", "Sold out");
            }
            case LIMIT_REACHED -> {
                // rare and per-user, so a DB check is affordable: it may be a retry whose Redis marker
                // was lost or isn't written yet
                var previous = orders.findByIdempotencyKey(userId, idempotencyKey);
                if (previous.isPresent()) {
                    count("flashsale_purchase_total", "replayed");
                    return new PurchaseResult(previous.get(), true);
                }
                count("flashsale_purchase_total", "limit_reached");
                throw ApiException.conflict("LIMIT_REACHED", "You can buy at most " + sale.perUserLimit() + " in this sale");
            }
            default -> { /* ALLOWED, or BYPASSED/NOT_LOADED: Postgres decides */ }
        }
        boolean tokensTaken = decision == StockGate.Decision.ALLOWED;

        // Bulkhead: when the gate is bypassed (Redis down or slow) the whole stampede lands here. Shed the overflow
        // with a retryable 503 instead of exhausting the pool that payments and health checks also need.
        boolean admitted;
        try {
            admitted = dbSlots.tryAcquire(2, java.util.concurrent.TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            admitted = false;
        }
        if (!admitted) {
            if (tokensTaken) gate.giveBack(saleId, userId, quantity);
            count("flashsale_purchase_total", "shed");
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "BUSY", "Too many buyers right now, please retry");
        }
        Attempt attempt;
        try {
            attempt = tx.execute(status -> reserveInDatabase(status, sale, userId, quantity, idempotencyKey));
        } catch (RuntimeException e) {
            if (tokensTaken) gate.giveBack(saleId, userId, quantity);
            count("flashsale_purchase_total", "error");
            throw e;
        } finally {
            dbSlots.release();
        }
        if (tokensTaken && (attempt == null || !attempt.created())) {
            gate.giveBack(saleId, userId, quantity);
        }
        if (attempt == null || attempt.rejection() != null) {
            String code = attempt == null ? "SOLD_OUT" : attempt.rejection();
            count("flashsale_purchase_total", code.toLowerCase());
            if ("SOLD_OUT".equals(code)) {
                // Redis said yes but Postgres said no: the gate was ahead of reality, resync it
                sales.inventory(saleId).ifPresent(inv -> gate.load(saleId, inv.available()));
                throw ApiException.conflict("SOLD_OUT", "Sold out");
            }
            throw ApiException.conflict(code, "You can buy at most " + sale.perUserLimit() + " in this sale");
        }
        if (attempt.created()) gate.rememberOrder(userId, idempotencyKey, attempt.order().id());
        count("flashsale_purchase_total", attempt.created() ? "reserved" : "replayed");
        return new PurchaseResult(attempt.order(), !attempt.created());
    }

    // Sale definitions (price, limit, window) don't change during a sale: cache them briefly in memory
    private record CachedSale(Sale sale, long expiresAtNanos) {}
    private final java.util.Map<Long, CachedSale> saleCache = new java.util.concurrent.ConcurrentHashMap<>();
    private final java.util.concurrent.locks.ReentrantLock saleLoadLock = new java.util.concurrent.locks.ReentrantLock();
    private static final long SALE_CACHE_NANOS = java.time.Duration.ofSeconds(10).toNanos();

    private Sale cachedSale(long saleId) {
        long now = System.nanoTime();
        CachedSale c = saleCache.get(saleId);
        if (c != null && now < c.expiresAtNanos()) return c.sale();
        // one loader at a time: when the doors open, thousands of buyers miss the cold cache together.
        // ReentrantLock, not synchronized/compute(): those pin virtual threads on Java 21
        saleLoadLock.lock();
        try {
            c = saleCache.get(saleId);
            if (c != null && System.nanoTime() < c.expiresAtNanos()) return c.sale();
            Sale sale = sales.findSale(saleId).orElseThrow(() -> ApiException.notFound("Sale " + saleId));
            saleCache.put(saleId, new CachedSale(sale, System.nanoTime() + SALE_CACHE_NANOS));
            return sale;
        } finally {
            saleLoadLock.unlock();
        }
    }

    /**
     * The inventory row is the one lock every buyer of a sale contends for, so it is taken LAST: it is held
     * only for the commit, not across the other statements.
     */
    private Attempt reserveInDatabase(org.springframework.transaction.TransactionStatus status, Sale sale, String userId, int quantity, String idempotencyKey) {
        orders.lockUserSale(userId, sale.id());
        var existing = orders.findByIdempotencyKey(userId, idempotencyKey);
        if (existing.isPresent()) return Attempt.existing(existing.get());

        if (orders.unitsHeldByUser(userId, sale.id()) + quantity > sale.perUserLimit()) {
            return Attempt.rejected("LIMIT_REACHED");
        }
        Order order = orders.insertReserved(UUID.randomUUID(), sale.id(), userId, quantity,
                        sale.priceCents() * quantity, idempotencyKey)
                .orElseThrow(() -> new IllegalStateException("Idempotency key conflict under lock"));
        outbox.append("OrderReserved", order);
        if (!sales.reserve(sale.id(), quantity)) {
            status.setRollbackOnly();            // undo the order and its event
            return Attempt.rejected("SOLD_OUT");
        }
        return Attempt.created(order);
    }

    // ------------------------------------------------------------------ queries

    public Order get(UUID orderId, String userId) {
        Order o = orders.find(orderId).orElseThrow(() -> ApiException.notFound("Order " + orderId));
        // other users' orders are reported as missing, not forbidden (no order-id probing)
        if (!o.userId().equals(userId)) throw ApiException.notFound("Order " + orderId);
        return o;
    }

    // ------------------------------------------------------------------ payment

    public Order pay(UUID orderId, String userId) {
        MDC.put("orderId", orderId.toString());
        try {
            // 1) claim: RESERVED -> PAYMENT_PENDING (short transaction, row lock released before the network call)
            Order claimed = tx.execute(status -> {
                Order o = orders.findForUpdate(orderId)
                        .filter(found -> found.userId().equals(userId))
                        .orElseThrow(() -> ApiException.notFound("Order " + orderId));
                return switch (o.status()) {
                    case PAID, CONFIRMED -> o; // idempotent: already paid
                    case PAYMENT_PENDING -> throw ApiException.conflict("PAYMENT_IN_PROGRESS", "Payment is already being processed");
                    case RESERVED -> orders.transition(orderId, OrderStatus.RESERVED, OrderStatus.PAYMENT_PENDING, null, null)
                            .orElseThrow();
                    default -> throw new ApiException(HttpStatus.CONFLICT, "ORDER_NOT_PAYABLE",
                            "This order can no longer be paid (" + o.status() + ")");
                };
            });
            if (claimed.status() != OrderStatus.PAYMENT_PENDING) return claimed;

            // 2) call the provider with no database locks held
            PaymentGateway.Result result = paymentTimer.record(
                    () -> payments.charge(orderId, claimed.amountCents(), userId));

            // 3) settle
            Order settled = tx.execute(status -> result.success() ? settlePaid(claimed, result) : settleFailed(claimed, result));
            count("flashsale_payment_total", result.success() ? "success" : "failed");
            return settled;
        } finally {
            MDC.remove("orderId");
        }
    }

    private Order settlePaid(Order order, PaymentGateway.Result result) {
        Order paid = orders.transition(order.id(), OrderStatus.PAYMENT_PENDING, OrderStatus.PAID, result.reference(), null)
                .orElseThrow(() -> new IllegalStateException("Order left PAYMENT_PENDING unexpectedly"));
        outbox.append("OrderPaid", paid);
        sales.markSold(order.saleId(), order.quantity());   // hot row last
        return paid;
    }

    private Order settleFailed(Order order, PaymentGateway.Result result) {
        Order failed = orders.transition(order.id(), OrderStatus.PAYMENT_PENDING, OrderStatus.PAYMENT_FAILED, null,
                        result.failureReason())
                .orElseThrow(() -> new IllegalStateException("Order left PAYMENT_PENDING unexpectedly"));
        outbox.append("OrderPaymentFailed", failed);
        sales.release(order.saleId(), order.quantity());    // hot row last
        if (!props.faults().skipStockGiveback()) {
            afterCommit(() -> gate.giveBack(order.saleId(), order.userId(), order.quantity()));
        }
        log.info("Payment failed for order {}: {}", order.id(), result.failureReason());
        return failed;
    }

    /** Release-pipeline drills only (see {@link FlashSaleProperties.Faults}); a no-op unless configured. */
    private void injectCheckoutFaults() {
        var faults = props.faults();
        if (!faults.checkoutDelay().isZero()) {
            try {
                Thread.sleep(faults.checkoutDelay());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        if (faults.checkoutErrorRate() > 0 && java.util.concurrent.ThreadLocalRandom.current().nextDouble() < faults.checkoutErrorRate()) {
            throw new IllegalStateException("Injected checkout fault");
        }
    }

    // ------------------------------------------------------------------ payment reconciliation

    /**
     * Settles orders stuck in PAYMENT_PENDING by asking the provider what happened. Runs only on orders older
     * than {@code reconcile-after}, which must exceed the provider call timeout, so it never races a live call.
     * Each settle is a conditional transition: with several instances, exactly one wins.
     */
    @Scheduled(fixedDelayString = "${flashsale.jobs.reconcile-interval}")
    public void reconcileStuckPayments() {
        try {
            for (Order o : orders.findStuckPayments(props.payment().reconcileAfter(), 50)) {
                PaymentGateway.Lookup lookup = payments.lookup(o.id());   // network call, no locks held
                boolean paid = lookup.status() == PaymentGateway.ChargeStatus.SUCCEEDED;
                Boolean settled = tx.execute(status -> paid
                        ? orders.transition(o.id(), OrderStatus.PAYMENT_PENDING, OrderStatus.PAID, lookup.reference(), null)
                                .map(p -> { outbox.append("OrderPaid", p); sales.markSold(o.saleId(), o.quantity()); return true; })
                                .orElse(false)
                        : orders.transition(o.id(), OrderStatus.PAYMENT_PENDING, OrderStatus.PAYMENT_FAILED, null,
                                        lookup.status() == PaymentGateway.ChargeStatus.FAILED ? "card_declined" : "payment_abandoned")
                                .map(f -> {
                                    outbox.append("OrderPaymentFailed", f);
                                    sales.release(o.saleId(), o.quantity());
                                    afterCommit(() -> gate.giveBack(o.saleId(), o.userId(), o.quantity()));
                                    return true;
                                })
                                .orElse(false));
                if (Boolean.TRUE.equals(settled)) {
                    registry.counter("flashsale_payments_reconciled_total", "result", paid ? "paid" : "failed").increment();
                    log.info("Reconciled stuck payment {} -> {}", o.id(), paid ? "PAID" : "PAYMENT_FAILED");
                }
            }
        } catch (RuntimeException e) {
            log.warn("Payment reconciliation run failed, will retry: {}", e.getMessage());
        }
    }

    // ------------------------------------------------------------------ expiry

    /** Releases stock held by reservations that were never paid. */
    @Scheduled(fixedDelayString = "${flashsale.jobs.expiry-interval}")
    public void expireStaleReservations() {
        try {
            Integer n;
            do {
                n = tx.execute(status -> {
                    List<Order> stale = orders.claimExpired(props.reservationTtl(), 100);
                    List<Order> expired = new ArrayList<>();
                    for (Order o : stale) {
                        orders.transition(o.id(), OrderStatus.RESERVED, OrderStatus.EXPIRED, null, "reservation_timeout")
                                .ifPresent(e -> {
                                    outbox.append("OrderExpired", e);
                                    expired.add(o);
                                });
                    }
                    // one update per sale, last and in a fixed order (no deadlocks between instances)
                    var perSale = new java.util.TreeMap<Long, Integer>();
                    expired.forEach(o -> perSale.merge(o.saleId(), o.quantity(), Integer::sum));
                    perSale.forEach(sales::release);
                    afterCommit(() -> expired.forEach(o -> gate.giveBack(o.saleId(), o.userId(), o.quantity())));
                    expiredCounter.increment(expired.size());
                    return stale.size();
                });
            } while (n != null && n == 100);
        } catch (RuntimeException e) {
            log.warn("Reservation expiry run failed, will retry: {}", e.getMessage());
        }
    }

    private static void afterCommit(Runnable action) {
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCommit() { action.run(); }
        });
    }

    public Inventory inventory(long saleId) {
        return sales.inventory(saleId).orElseThrow(() -> ApiException.notFound("Sale " + saleId));
    }
}
