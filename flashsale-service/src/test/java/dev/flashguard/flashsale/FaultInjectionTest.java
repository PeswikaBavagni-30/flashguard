package dev.flashguard.flashsale;

import static org.assertj.core.api.Assertions.assertThat;

import dev.flashguard.flashsale.order.Order;
import dev.flashguard.flashsale.order.OrderStatus;
import dev.flashguard.flashsale.sale.Sale;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.test.context.TestPropertySource;

/**
 * The "silent" bad release used by the canary drill: a declined payment frees the unit in Postgres but
 * the Redis gate never gets it back. Every request still succeeds quickly, so HTTP dashboards stay green;
 * only the business invariant (REDIS_BEHIND = stock shown as sold out) sees it.
 */
@TestPropertySource(properties = "flashsale.faults.skip-stock-giveback=true")
class FaultInjectionTest extends IntegrationTestBase {

    @Test
    void lostStockGiveBackIsInvisibleToHttpButCaughtAsRedisBehind() {
        Sale sale = newSale(1, 1);
        Order order = orderService.purchase(sale.id(), "unlucky", 1, UUID.randomUUID().toString()).order();
        paymentGateway.configure(Duration.ZERO, 1.0);

        Order failed = orderService.pay(order.id(), "unlucky");

        assertThat(failed.status()).isEqualTo(OrderStatus.PAYMENT_FAILED);   // the API call itself "worked"
        assertThat(saleService.inventory(sale.id()).available()).isEqualTo(1); // stock is back in Postgres...
        assertThat(redis.opsForValue().get("sale:" + sale.id() + ":stock")).isEqualTo("0"); // ...but not in the gate

        invariants.check(sale.id());             // drift must persist across two checks (ignores in-flight blips)
        var report = invariants.check(sale.id());
        assertThat(report.redisDrift()).isEqualTo(-1);
        assertThat(report.violations()).contains("REDIS_BEHIND");
        assertThat(report.healthy()).isFalse();

        // recovery action: rebuild the gate from Postgres; the unit is sellable again
        saleService.resyncGate(sale.id());
        assertThat(invariants.check(sale.id()).redisDrift()).isZero();
        paymentGateway.configure(Duration.ZERO, 0.0);
        assertThat(orderService.purchase(sale.id(), "next-in-line", 1, UUID.randomUUID().toString()).order().status())
                .isEqualTo(OrderStatus.RESERVED);
    }
}
