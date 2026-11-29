package dev.flashguard.flashsale.fulfillment;

import dev.flashguard.flashsale.order.OrderRepository;
import dev.flashguard.flashsale.order.OrderStatus;
import dev.flashguard.flashsale.outbox.OrderEvent;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

/**
 * Fulfillment: turns OrderPaid events into customer confirmations.
 *
 * Kafka is at-least-once (the outbox relay may re-send after a crash, consumers may re-read after a
 * rebalance), so the handler is idempotent twice over: processed_events dedupes by event id, and
 * order_confirmations has one row per order. A redelivered event can never confirm an order twice.
 */
@Component
public class OrderEventsConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsConsumer.class);
    static final String CONSUMER = "fulfillment";

    private final JdbcTemplate jdbc;
    private final OrderRepository orders;
    private final TransactionTemplate tx;
    private final JsonMapper json;
    private final MeterRegistry registry;

    public OrderEventsConsumer(JdbcTemplate jdbc, OrderRepository orders, TransactionTemplate tx, JsonMapper json,
                               MeterRegistry registry) {
        this.jdbc = jdbc;
        this.orders = orders;
        this.tx = tx;
        this.json = json;
        this.registry = registry;
    }

    @KafkaListener(topics = "${flashsale.kafka-topic}", groupId = CONSUMER)
    public void onEvent(String payload) {
        OrderEvent event;
        try {
            event = json.readValue(payload, OrderEvent.class);
        } catch (RuntimeException e) {
            registry.counter("flashsale_events_total", "type", "unparseable", "result", "skipped").increment();
            log.error("Skipping unparseable order event: {}", payload, e);
            return;
        }
        handle(event);
    }

    /** Public so tests can deliver the same event twice. */
    public void handle(OrderEvent event) {
        String result = tx.execute(status -> {
            int fresh = jdbc.update("INSERT INTO processed_events (event_id, consumer) VALUES (?, ?) ON CONFLICT DO NOTHING",
                    event.eventId(), CONSUMER);
            if (fresh == 0) return "duplicate";
            if (!"OrderPaid".equals(event.type())) return "ignored";

            // CAS on status + one confirmation row per order
            boolean confirmed = orders.transition(event.orderId(), OrderStatus.PAID, OrderStatus.CONFIRMED, null, null)
                    .isPresent();
            int inserted = jdbc.update("INSERT INTO order_confirmations (order_id) VALUES (?) ON CONFLICT DO NOTHING",
                    event.orderId());
            if (!confirmed || inserted == 0) return "already_confirmed";
            // In production this is where the email/SMS/push is sent (the row above makes it send-once)
            log.info("Order {} confirmed for user {}", event.orderId(), event.userId());
            return "confirmed";
        });
        registry.counter("flashsale_events_total", "type", event.type(), "result", String.valueOf(result)).increment();
    }
}
