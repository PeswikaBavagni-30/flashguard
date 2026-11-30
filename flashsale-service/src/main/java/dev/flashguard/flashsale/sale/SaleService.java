package dev.flashguard.flashsale.sale;

import dev.flashguard.flashsale.api.ApiException;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Service
public class SaleService {

    private final SaleRepository sales;
    private final StockGate gate;

    public SaleService(SaleRepository sales, StockGate gate) {
        this.sales = sales;
        this.gate = gate;
    }

    @Transactional
    public Sale createSale(String sku, String name, long priceCents, int totalStock, int perUserLimit,
                           Instant startsAt, Duration duration) {
        if (totalStock <= 0 || perUserLimit <= 0 || priceCents <= 0 || duration.isNegative() || duration.isZero()) {
            throw new IllegalArgumentException("stock, limit, price and duration must be positive");
        }
        long productId = sales.upsertProduct(sku, name, priceCents);
        long saleId = sales.insertSale(productId, totalStock, perUserLimit, startsAt, startsAt.plus(duration));
        // only expose the stock in Redis once the sale row is committed
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCommit() { gate.load(saleId, totalStock); }
        });
        return sales.findSale(saleId).orElseThrow();
    }

    public Sale get(long saleId) {
        return sales.findSale(saleId).orElseThrow(() -> ApiException.notFound("Sale " + saleId));
    }

    public Inventory inventory(long saleId) {
        return sales.inventory(saleId).orElseThrow(() -> ApiException.notFound("Inventory for sale " + saleId));
    }

    /**
     * Recovery action: bring the Redis gate back in line with Postgres.
     *
     * <p>Overwriting Redis with the Postgres count would race with purchases in flight (token already taken
     * from Redis, row not yet committed) and leave Redis AHEAD. Instead the persistent drift is measured
     * over several samples (in-flight purchases only ever make Redis look lower, so the largest sample is
     * the real drift) and corrected with an atomic INCRBY that cannot cancel concurrent decrements.
     */
    public Map<String, Object> resyncGate(long saleId) {
        Integer before;
        try {
            before = gate.readStrict(saleId).orElse(null);
        } catch (RuntimeException e) {               // unreachable is not "empty": don't guess, let the caller retry
            throw new ApiException(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "GATE_UNAVAILABLE",
                    "Redis is not reachable yet: " + e.getMessage());
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("saleId", saleId);
        out.put("redisBefore", before);
        if (before == null) {                          // key really gone (Redis restarted empty): load, then correct
            int available = inventory(saleId).available();
            gate.loadIfAbsent(saleId, available);
            out.put("loaded", available);
        }
        int drift = Integer.MIN_VALUE;
        for (int i = 0; i < 5; i++) {
            Integer redisNow = gate.peek(saleId);
            int dbNow = inventory(saleId).available();
            if (redisNow != null) drift = Math.max(drift, redisNow - dbNow);
            if (i < 4) sleepQuietly(200);
        }
        if (drift != 0 && drift != Integer.MIN_VALUE) gate.adjust(saleId, -drift);
        out.put("correctedBy", drift == Integer.MIN_VALUE ? 0 : -drift);
        out.put("redisAfter", gate.peek(saleId));
        return out;
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Missing counters (Redis flush) are rebuilt from the database; existing ones are left alone. */
    @EventListener(ApplicationReadyEvent.class)
    public void warmStockGate() {
        for (Sale s : sales.activeSales(Instant.now())) {
            sales.inventory(s.id()).ifPresent(inv -> gate.loadIfAbsent(s.id(), inv.available()));
        }
    }
}
