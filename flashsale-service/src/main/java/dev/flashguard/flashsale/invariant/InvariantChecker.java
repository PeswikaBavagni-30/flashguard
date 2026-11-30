package dev.flashguard.flashsale.invariant;

import dev.flashguard.flashsale.sale.Inventory;
import dev.flashguard.flashsale.sale.Sale;
import dev.flashguard.flashsale.sale.SaleRepository;
import dev.flashguard.flashsale.sale.StockGate;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.ToDoubleFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Continuously checks business invariants that infrastructure metrics can't see.
 * A server can be "green" (low CPU, 200 OKs) while selling stock it doesn't have; this catches that.
 *
 *   OVERSOLD            units committed by orders  > total stock
 *   INVENTORY_MISMATCH  counters (reserved/sold) != what the orders actually hold
 *   STUCK_PAYMENTS      orders stuck in PAYMENT_PENDING (provider hang or crash mid-payment)
 *   CONFIRMATION_LAG    paid orders not confirmed (Kafka / consumer trouble)
 *   REDIS_BEHIND        gate shows less stock than exists for 2 checks in a row: customers see
 *                       "sold out" while stock remains = lost revenue
 *   REDIS_AHEAD         gate shows more stock than exists: DB absorbs the extra load (no oversell)
 */
@Component
public class InvariantChecker {

    private static final Logger log = LoggerFactory.getLogger(InvariantChecker.class);

    private final SaleRepository sales;
    private final StockGate gate;
    private final JdbcTemplate jdbc;
    private final MeterRegistry registry;
    private final dev.flashguard.flashsale.config.FlashSaleProperties props;
    private final Map<Long, BusinessHealthReport> latest = new ConcurrentHashMap<>();
    private final Map<Long, Integer> previousDrift = new ConcurrentHashMap<>();

    public InvariantChecker(SaleRepository sales, StockGate gate, JdbcTemplate jdbc, MeterRegistry registry,
                            dev.flashguard.flashsale.config.FlashSaleProperties props) {
        this.props = props;
        this.sales = sales;
        this.gate = gate;
        this.jdbc = jdbc;
        this.registry = registry;
    }

    @Scheduled(fixedDelayString = "${flashsale.jobs.invariant-interval}", initialDelay = 2000)
    public void checkAll() {
        try {
            for (Sale sale : sales.activeSales(Instant.now())) {
                check(sale.id());
            }
        } catch (RuntimeException e) {
            log.warn("Invariant check failed: {}", e.getMessage());
        }
    }

    public BusinessHealthReport check(long saleId) {
        // counters and orders in ONE statement: one snapshot, so a purchase committing between two reads
        // can never look like corruption
        Map<String, Object> o = jdbc.queryForMap("""
                SELECT i.total, i.available, i.reserved, i.sold AS sold_counter, o.* FROM inventory i,
                LATERAL (SELECT
                  COALESCE(SUM(quantity) FILTER (WHERE status IN ('RESERVED','PAYMENT_PENDING')), 0) AS held,
                  COALESCE(SUM(quantity) FILTER (WHERE status IN ('PAID','CONFIRMED')), 0)          AS sold,
                  COUNT(*) FILTER (WHERE status = 'PAYMENT_PENDING' AND updated_at < now() - make_interval(secs => ?)) AS stuck,
                  COUNT(*) FILTER (WHERE status = 'PAID' AND paid_at < now() - make_interval(secs => ?)) AS unconfirmed
                FROM orders WHERE sale_id = i.sale_id) o WHERE i.sale_id = ?""",
                (double) props.invariants().stuckPaymentAfter().toSeconds(),
                (double) props.invariants().unconfirmedAfter().toSeconds(), saleId);
        Inventory inv = new Inventory(saleId, ((Number) o.get("total")).intValue(), ((Number) o.get("available")).intValue(),
                ((Number) o.get("reserved")).intValue(), ((Number) o.get("sold_counter")).intValue());
        int held = ((Number) o.get("held")).intValue();
        int sold = ((Number) o.get("sold")).intValue();
        int stuck = ((Number) o.get("stuck")).intValue();
        int unconfirmed = ((Number) o.get("unconfirmed")).intValue();

        int oversold = Math.max(0, held + sold - inv.total());
        int mismatch = Math.abs(inv.reserved() - held) + Math.abs(inv.sold() - sold);
        Integer redis = gate.peek(saleId);
        // Redis and Postgres can't be read atomically, so traffic makes single readings off by a few units in
        // either direction. Real drift shows up in every sample: keep the reading closest to zero.
        Integer drift = redis == null ? null : redis - inv.available();
        for (int i = 0; i < 8 && drift != null && drift != 0; i++) {
            sleepQuietly(25);
            Integer redisNow = gate.peek(saleId);
            if (redisNow == null) break;
            int sample = redisNow - sales.inventory(saleId).orElseThrow().available();
            if (Math.abs(sample) < Math.abs(drift)) {
                drift = sample;
                redis = redisNow;
            }
        }

        List<String> violations = new ArrayList<>();
        if (oversold > 0) violations.add("OVERSOLD");
        if (mismatch > 0) violations.add("INVENTORY_MISMATCH");
        if (stuck > 0) violations.add("STUCK_PAYMENTS");
        if (unconfirmed > 0) violations.add("CONFIRMATION_LAG");
        if (drift != null) {
            // in-flight purchases make Redis briefly lower than Postgres: only a persistent gap is a problem
            Integer prev = previousDrift.put(saleId, drift);
            if (drift < 0 && prev != null && prev < 0) violations.add("REDIS_BEHIND");
            if (drift > 0) violations.add("REDIS_AHEAD");
        }

        BusinessHealthReport report = new BusinessHealthReport(saleId, Instant.now(), inv.total(), inv.available(),
                inv.reserved(), inv.sold(), held, sold, oversold, mismatch, stuck, unconfirmed, redis, drift,
                List.copyOf(violations));
        if (latest.put(saleId, report) == null) registerGauges(saleId);
        if (!violations.isEmpty()) log.warn("Business invariant violation on sale {}: {}", saleId, violations);
        return report;
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public Collection<BusinessHealthReport> reports() {
        return latest.values();
    }

    private void registerGauges(long saleId) {
        Tags tags = Tags.of("sale", String.valueOf(saleId));
        gauge("flashsale_oversold_units", tags, saleId, BusinessHealthReport::oversoldUnits);
        gauge("flashsale_inventory_mismatch_units", tags, saleId, BusinessHealthReport::inventoryMismatchUnits);
        gauge("flashsale_stock_available", tags, saleId, BusinessHealthReport::available);
        gauge("flashsale_stuck_orders", tags.and("state", "payment_pending"), saleId, BusinessHealthReport::stuckPaymentPending);
        gauge("flashsale_stuck_orders", tags.and("state", "paid_unconfirmed"), saleId, BusinessHealthReport::paidAwaitingConfirmation);
        gauge("flashsale_redis_drift_units", tags, saleId, r -> r.redisDrift() == null ? 0 : r.redisDrift());
        gauge("flashsale_business_healthy", tags, saleId, r -> r.healthy() ? 1 : 0);
    }

    private void gauge(String name, Tags tags, long saleId, ToDoubleFunction<BusinessHealthReport> f) {
        Gauge.builder(name, latest, m -> {
            BusinessHealthReport r = m.get(saleId);
            return r == null ? Double.NaN : f.applyAsDouble(r);
        }).tags(tags).register(registry);
    }
}
