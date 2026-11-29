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
     * Recovery action: overwrite the Redis gate with the authoritative Postgres count. Safe by construction:
     * a race with in-flight requests can only leave Redis slightly AHEAD (extra DB load), never cause an
     * oversell, because Postgres re-checks every reservation.
     */
    public Map<String, Object> resyncGate(long saleId) {
        Integer before = gate.peek(saleId);
        int available = inventory(saleId).available();
        gate.load(saleId, available);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("saleId", saleId);
        out.put("redisBefore", before);
        out.put("redisAfter", available);
        return out;
    }

    /** After a restart (or a Redis flush) the gate is rebuilt from the database. */
    @EventListener(ApplicationReadyEvent.class)
    public void warmStockGate() {
        for (Sale s : sales.activeSales(Instant.now())) {
            sales.inventory(s.id()).ifPresent(inv -> gate.load(s.id(), inv.available()));
        }
    }
}
