package dev.flashguard.flashsale;

import static org.assertj.core.api.Assertions.assertThat;

import dev.flashguard.flashsale.api.ApiException;
import dev.flashguard.flashsale.invariant.BusinessHealthReport;
import dev.flashguard.flashsale.order.OrderService;
import dev.flashguard.flashsale.sale.Inventory;
import dev.flashguard.flashsale.sale.Sale;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The core promise of a flash sale: under a stampede, never sell more than you have. */
class ConcurrencyTest extends IntegrationTestBase {

    /** Fires all tasks at the same instant (latch) on virtual threads; returns outcome -> count. */
    private Map<String, Integer> stampede(int requests, java.util.function.IntFunction<String> task) throws Exception {
        Map<String, AtomicInteger> outcomes = new ConcurrentHashMap<>();
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < requests; i++) {
                int n = i;
                futures.add(pool.submit(() -> {
                    start.await();
                    String outcome;
                    try {
                        outcome = task.apply(n);
                    } catch (ApiException e) {
                        outcome = e.code();
                    }
                    outcomes.computeIfAbsent(outcome, k -> new AtomicInteger()).incrementAndGet();
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> f : futures) f.get();
        }
        Map<String, Integer> result = new ConcurrentHashMap<>();
        outcomes.forEach((k, v) -> result.put(k, v.get()));
        return result;
    }

    @Test
    void thousandBuyersForHundredUnitsNeverOversells() throws Exception {
        Sale sale = newSale(100, 1);

        Map<String, Integer> outcomes = stampede(1000, i ->
                orderService.purchase(sale.id(), "user-" + i, 1, UUID.randomUUID().toString()).replayed()
                        ? "REPLAYED" : "RESERVED");

        assertThat(outcomes).containsEntry("RESERVED", 100).containsEntry("SOLD_OUT", 900);
        Inventory inv = saleService.inventory(sale.id());
        assertThat(inv.available()).isZero();
        assertThat(inv.reserved()).isEqualTo(100);
        Integer orderCount = jdbc.queryForObject("SELECT count(*) FROM orders WHERE sale_id = ?", Integer.class, sale.id());
        assertThat(orderCount).isEqualTo(100);

        BusinessHealthReport report = invariants.check(sale.id());
        assertThat(report.oversoldUnits()).isZero();
        assertThat(report.inventoryMismatchUnits()).isZero();
        assertThat(report.redisDrift()).isZero();
        assertThat(report.violations()).isEmpty();
    }

    @Test
    void oneUserHammeringWithDifferentKeysGetsOnlyTheirLimit() throws Exception {
        Sale sale = newSale(50, 2);

        Map<String, Integer> outcomes = stampede(60, i ->
                orderService.purchase(sale.id(), "greedy-user", 1, "key-" + i).replayed() ? "REPLAYED" : "RESERVED");

        assertThat(outcomes.get("RESERVED")).isEqualTo(2);
        assertThat(outcomes.get("LIMIT_REACHED")).isEqualTo(58);
        assertThat(saleService.inventory(sale.id()).available()).isEqualTo(48);
        assertThat(invariants.check(sale.id()).violations()).isEmpty();
    }

    @Test
    void retriedRequestWithSameIdempotencyKeyCreatesOneOrder() throws Exception {
        Sale sale = newSale(10, 1);
        Set<UUID> orderIds = ConcurrentHashMap.newKeySet();

        stampede(40, i -> {
            OrderService.PurchaseResult r = orderService.purchase(sale.id(), "retrying-user", 1, "same-key");
            orderIds.add(r.order().id());
            return r.replayed() ? "REPLAYED" : "RESERVED";
        });

        assertThat(orderIds).hasSize(1);
        assertThat(saleService.inventory(sale.id()).reserved()).isEqualTo(1);
        // the losers got LIMIT_REACHED from the gate or a replay of the winner's order, never a second order
        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders WHERE sale_id = ?", Integer.class, sale.id())).isEqualTo(1);
    }

    @Test
    void lostRedisStateIsRebuiltFromPostgres() {
        Sale sale = newSale(5, 1);
        redis.delete("sale:" + sale.id() + ":stock"); // e.g. Redis restarted with no persistence

        OrderService.PurchaseResult r = orderService.purchase(sale.id(), "after-flush", 1, "k1");

        assertThat(r.replayed()).isFalse();
        assertThat(redis.opsForValue().get("sale:" + sale.id() + ":stock")).isEqualTo("4");
    }
}
