package dev.flashguard.flashsale.order;

import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class OrderRepository {

    static final RowMapper<Order> ORDER = (rs, i) -> {
        Timestamp paid = rs.getTimestamp("paid_at");
        return new Order(rs.getObject("id", UUID.class), rs.getLong("sale_id"), rs.getString("user_id"),
                rs.getInt("quantity"), rs.getLong("amount_cents"), OrderStatus.valueOf(rs.getString("status")),
                rs.getString("payment_ref"), rs.getString("failure_reason"),
                rs.getTimestamp("created_at").toInstant(), paid == null ? null : paid.toInstant());
    };

    private final JdbcTemplate jdbc;

    public OrderRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<Order> find(UUID id) {
        return jdbc.query("SELECT * FROM orders WHERE id = ?", ORDER, id).stream().findFirst();
    }

    public Optional<Order> findForUpdate(UUID id) {
        return jdbc.query("SELECT * FROM orders WHERE id = ? FOR UPDATE", ORDER, id).stream().findFirst();
    }

    public Optional<Order> findByIdempotencyKey(String userId, String key) {
        return jdbc.query("SELECT * FROM orders WHERE user_id = ? AND idempotency_key = ?", ORDER, userId, key)
                .stream().findFirst();
    }

    /** Serialises one user's concurrent purchases for one sale (per-user limit check). */
    public void lockUserSale(String userId, long saleId) {
        jdbc.query("SELECT pg_advisory_xact_lock(hashtextextended(?, ?))", rs -> null, userId, saleId);
    }

    /** Units this user currently holds or bought in this sale. */
    public int unitsHeldByUser(String userId, long saleId) {
        Integer n = jdbc.queryForObject("""
                SELECT COALESCE(SUM(quantity), 0) FROM orders
                WHERE user_id = ? AND sale_id = ? AND status IN ('RESERVED','PAYMENT_PENDING','PAID','CONFIRMED')""",
                Integer.class, userId, saleId);
        return n == null ? 0 : n;
    }

    /** @return the new order, or empty if this idempotency key was already used (concurrent retry). */
    public Optional<Order> insertReserved(UUID id, long saleId, String userId, int quantity, long amountCents,
                                          String idempotencyKey) {
        return jdbc.query("""
                INSERT INTO orders (id, sale_id, user_id, quantity, amount_cents, status, idempotency_key)
                VALUES (?, ?, ?, ?, ?, 'RESERVED', ?)
                ON CONFLICT (user_id, idempotency_key) DO NOTHING
                RETURNING *""", ORDER, id, saleId, userId, quantity, amountCents, idempotencyKey).stream().findFirst();
    }

    /** Compare-and-set on status, so concurrent transitions can't both win. */
    public Optional<Order> transition(UUID id, OrderStatus from, OrderStatus to, String paymentRef, String failureReason) {
        return jdbc.query("""
                UPDATE orders SET status = ?, updated_at = now(),
                    payment_ref = COALESCE(?, payment_ref), failure_reason = COALESCE(?, failure_reason),
                    paid_at = CASE WHEN ? = 'PAID' THEN now() ELSE paid_at END
                WHERE id = ? AND status = ?
                RETURNING *""", ORDER, to.name(), paymentRef, failureReason, to.name(), id, from.name())
                .stream().findFirst();
    }

    /** Orders left in PAYMENT_PENDING (e.g. the instance died between charge and settle). */
    public List<Order> findStuckPayments(Duration olderThan, int limit) {
        return jdbc.query("""
                SELECT * FROM orders WHERE status = 'PAYMENT_PENDING' AND updated_at < now() - make_interval(secs => ?)
                ORDER BY updated_at LIMIT ?""", ORDER, (double) olderThan.toSeconds(), limit);
    }

    /** Unpaid reservations older than the TTL, locked so only one instance expires each. */
    public List<Order> claimExpired(Duration ttl, int limit) {
        return jdbc.query("""
                SELECT * FROM orders WHERE status = 'RESERVED' AND created_at < now() - make_interval(secs => ?)
                ORDER BY created_at LIMIT ? FOR UPDATE SKIP LOCKED""", ORDER, (double) ttl.toSeconds(), limit);
    }
}
