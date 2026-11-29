package dev.flashguard.flashsale.outbox;

import dev.flashguard.flashsale.order.Order;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Repository
public class OutboxRepository {

    public record Pending(long id, UUID eventId, UUID aggregateId, String payload) {}

    private final JdbcTemplate jdbc;
    private final JsonMapper json;

    public OutboxRepository(JdbcTemplate jdbc, JsonMapper json) {
        this.jdbc = jdbc;
        this.json = json;
    }

    /** Must run inside the transaction that changes the order. */
    @Transactional(propagation = Propagation.MANDATORY)
    public void append(String type, Order order) {
        OrderEvent event = new OrderEvent(UUID.randomUUID(), type, order.id(), order.saleId(), order.userId(),
                order.quantity(), order.amountCents(), Instant.now());
        jdbc.update("INSERT INTO outbox_events (event_id, aggregate_id, event_type, payload) VALUES (?, ?, ?, ?::jsonb)",
                event.eventId(), order.id(), type, json.writeValueAsString(event));
    }

    /** Claims a batch; SKIP LOCKED lets several app instances relay in parallel without double-sending. */
    public List<Pending> claimBatch(int limit) {
        return jdbc.query("""
                SELECT id, event_id, aggregate_id, payload::text AS payload FROM outbox_events
                WHERE published_at IS NULL ORDER BY id LIMIT ? FOR UPDATE SKIP LOCKED""",
                (rs, i) -> new Pending(rs.getLong("id"), rs.getObject("event_id", UUID.class),
                        rs.getObject("aggregate_id", UUID.class), rs.getString("payload")), limit);
    }

    public void markPublished(List<Long> ids) {
        if (ids.isEmpty()) return;
        jdbc.update("UPDATE outbox_events SET published_at = now() WHERE id = ANY (?)",
                (Object) ids.toArray(Long[]::new));
    }

    /** Age of the oldest unpublished event: a business-visible signal of Kafka trouble. */
    public double oldestUnpublishedSeconds() {
        Double v = jdbc.queryForObject("""
                SELECT EXTRACT(EPOCH FROM (now() - min(created_at))) FROM outbox_events WHERE published_at IS NULL""",
                Double.class);
        return v == null ? 0 : v;
    }
}
