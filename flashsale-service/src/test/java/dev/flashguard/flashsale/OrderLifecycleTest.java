package dev.flashguard.flashsale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import dev.flashguard.flashsale.api.ApiException;
import dev.flashguard.flashsale.fulfillment.OrderEventsConsumer;
import dev.flashguard.flashsale.order.Order;
import dev.flashguard.flashsale.order.OrderStatus;
import dev.flashguard.flashsale.outbox.OrderEvent;
import dev.flashguard.flashsale.sale.Inventory;
import dev.flashguard.flashsale.sale.Sale;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

class OrderLifecycleTest extends IntegrationTestBase {

    @Autowired OrderEventsConsumer consumer;

    private Order reserve(Sale sale, String user) {
        return orderService.purchase(sale.id(), user, 1, UUID.randomUUID().toString()).order();
    }

    @Test
    void paidOrderIsSoldAndConfirmedThroughKafka() {
        Sale sale = newSale(3, 1);
        Order order = reserve(sale, "buyer");

        Order paid = orderService.pay(order.id(), "buyer");

        assertThat(paid.status()).isEqualTo(OrderStatus.PAID);
        assertThat(paid.paymentRef()).startsWith("pay_");
        Inventory inv = saleService.inventory(sale.id());
        assertThat(inv.sold()).isEqualTo(1);
        assertThat(inv.reserved()).isZero();
        // outbox -> Kafka -> fulfillment consumer -> CONFIRMED
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(orderService.get(order.id(), "buyer").status()).isEqualTo(OrderStatus.CONFIRMED));
        assertThat(jdbc.queryForObject("SELECT count(*) FROM order_confirmations WHERE order_id = ?", Integer.class, order.id()))
                .isEqualTo(1);
        assertThat(invariants.check(sale.id()).violations()).isEmpty();
    }

    @Test
    void payingTwiceIsIdempotent() {
        Sale sale = newSale(3, 1);
        Order order = reserve(sale, "double-clicker");
        Order first = orderService.pay(order.id(), "double-clicker");
        Order second = orderService.pay(order.id(), "double-clicker");

        assertThat(second.paymentRef()).isEqualTo(first.paymentRef());
        assertThat(saleService.inventory(sale.id()).sold()).isEqualTo(1);
    }

    @Test
    void failedPaymentReleasesStockInPostgresAndRedis() {
        Sale sale = newSale(1, 1);
        Order order = reserve(sale, "unlucky");
        assertThat(redis.opsForValue().get("sale:" + sale.id() + ":stock")).isEqualTo("0");
        paymentGateway.configure(Duration.ZERO, 1.0); // provider declines everything

        Order failed = orderService.pay(order.id(), "unlucky");

        assertThat(failed.status()).isEqualTo(OrderStatus.PAYMENT_FAILED);
        assertThat(failed.failureReason()).isEqualTo("card_declined");
        assertThat(saleService.inventory(sale.id()).available()).isEqualTo(1);
        assertThat(redis.opsForValue().get("sale:" + sale.id() + ":stock")).isEqualTo("1");
        // the unit is genuinely sellable again
        paymentGateway.configure(Duration.ZERO, 0.0);
        assertThat(reserve(sale, "next-in-line").status()).isEqualTo(OrderStatus.RESERVED);
    }

    @Test
    void unpaidReservationExpiresAndStockReturns() {
        Sale sale = newSale(1, 1);
        Order order = reserve(sale, "forgetful");
        jdbc.update("UPDATE orders SET created_at = now() - interval '1 hour' WHERE id = ?", order.id());

        orderService.expireStaleReservations();

        assertThat(orderService.get(order.id(), "forgetful").status()).isEqualTo(OrderStatus.EXPIRED);
        assertThat(saleService.inventory(sale.id()).available()).isEqualTo(1);
        assertThatThrownBy(() -> orderService.pay(order.id(), "forgetful"))
                .isInstanceOf(ApiException.class).extracting("code").isEqualTo("ORDER_NOT_PAYABLE");
    }

    @Test
    void redeliveredPaidEventConfirmsOnlyOnce() {
        Sale sale = newSale(2, 1);
        Order order = reserve(sale, "dup-victim");
        Order paid = orderService.pay(order.id(), "dup-victim");
        await().atMost(Duration.ofSeconds(30)).until(() ->
                orderService.get(order.id(), "dup-victim").status() == OrderStatus.CONFIRMED);

        // the same event arriving again (relay re-send / consumer rebalance) and a different
        // event id for the same payment (e.g. a buggy producer): neither may confirm twice
        String eventId = jdbc.queryForObject(
                "SELECT event_id::text FROM outbox_events WHERE aggregate_id = ? AND event_type = 'OrderPaid'",
                String.class, order.id());
        OrderEvent redelivered = new OrderEvent(UUID.fromString(eventId), "OrderPaid", paid.id(), sale.id(),
                "dup-victim", 1, paid.amountCents(), Instant.now());
        consumer.handle(redelivered);
        consumer.handle(new OrderEvent(UUID.randomUUID(), "OrderPaid", paid.id(), sale.id(), "dup-victim", 1,
                paid.amountCents(), Instant.now()));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM order_confirmations WHERE order_id = ?", Integer.class, order.id()))
                .isEqualTo(1);
    }

    @Test
    void invariantCheckerCatchesCountersThatDisagreeWithOrders() {
        Sale sale = newSale(10, 1);
        reserve(sale, "honest-buyer");
        // a "bug" that keeps the counters internally consistent but holds stock no order owns:
        // the DB constraint can't catch this, the business invariant must
        jdbc.update("UPDATE inventory SET available = available - 2, reserved = reserved + 2 WHERE sale_id = ?", sale.id());

        var report = invariants.check(sale.id());

        assertThat(report.violations()).contains("INVENTORY_MISMATCH");
        assertThat(report.inventoryMismatchUnits()).isEqualTo(2);
        assertThat(report.healthy()).isFalse();
    }

    @Test
    void otherUsersCannotSeeOrPayYourOrder() {
        Sale sale = newSale(2, 1);
        Order order = reserve(sale, "owner");
        assertThatThrownBy(() -> orderService.get(order.id(), "attacker")).extracting("code").isEqualTo("NOT_FOUND");
        assertThatThrownBy(() -> orderService.pay(order.id(), "attacker")).extracting("code").isEqualTo("NOT_FOUND");
    }
}
