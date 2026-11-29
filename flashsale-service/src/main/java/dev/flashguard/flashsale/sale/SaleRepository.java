package dev.flashguard.flashsale.sale;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

@Repository
public class SaleRepository {

    private static final RowMapper<Sale> SALE = (rs, i) -> new Sale(
            rs.getLong("id"), rs.getLong("product_id"), rs.getString("sku"), rs.getString("name"),
            rs.getLong("price_cents"), rs.getInt("total_stock"), rs.getInt("per_user_limit"),
            rs.getTimestamp("starts_at").toInstant(), rs.getTimestamp("ends_at").toInstant());

    private static final RowMapper<Inventory> INVENTORY = (rs, i) -> new Inventory(
            rs.getLong("sale_id"), rs.getInt("total"), rs.getInt("available"), rs.getInt("reserved"), rs.getInt("sold"));

    private final JdbcTemplate jdbc;

    public SaleRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public long upsertProduct(String sku, String name, long priceCents) {
        return jdbc.queryForObject("""
                INSERT INTO products (sku, name, price_cents) VALUES (?, ?, ?)
                ON CONFLICT (sku) DO UPDATE SET name = EXCLUDED.name, price_cents = EXCLUDED.price_cents
                RETURNING id""", Long.class, sku, name, priceCents);
    }

    public long insertSale(long productId, int totalStock, int perUserLimit, Instant startsAt, Instant endsAt) {
        long saleId = jdbc.queryForObject("""
                INSERT INTO flash_sales (product_id, total_stock, per_user_limit, starts_at, ends_at)
                VALUES (?, ?, ?, ?, ?) RETURNING id""", Long.class,
                productId, totalStock, perUserLimit, Timestamp.from(startsAt), Timestamp.from(endsAt));
        jdbc.update("INSERT INTO inventory (sale_id, total, available) VALUES (?, ?, ?)", saleId, totalStock, totalStock);
        return saleId;
    }

    public Optional<Sale> findSale(long saleId) {
        return jdbc.query("""
                SELECT s.*, p.sku, p.name, p.price_cents FROM flash_sales s JOIN products p ON p.id = s.product_id
                WHERE s.id = ?""", SALE, saleId).stream().findFirst();
    }

    public List<Sale> activeSales(Instant now) {
        return jdbc.query("""
                SELECT s.*, p.sku, p.name, p.price_cents FROM flash_sales s JOIN products p ON p.id = s.product_id
                WHERE s.ends_at > CAST(? AS timestamptz) - interval '1 day' ORDER BY s.id""", SALE, Timestamp.from(now));
    }

    public Optional<Inventory> inventory(long saleId) {
        return jdbc.query("SELECT * FROM inventory WHERE sale_id = ?", INVENTORY, saleId).stream().findFirst();
    }

    /**
     * The oversell guard: succeeds only if enough stock is available at commit time.
     * Postgres row locking serialises concurrent updates on the same row, and the WHERE clause is
     * re-evaluated after the lock is acquired, so two buyers can never both take the last unit.
     */
    public boolean reserve(long saleId, int quantity) {
        return jdbc.update("""
                UPDATE inventory SET available = available - ?, reserved = reserved + ?, updated_at = now()
                WHERE sale_id = ? AND available >= ?""", quantity, quantity, saleId, quantity) == 1;
    }

    /** reserved -> sold (payment captured) */
    public void markSold(long saleId, int quantity) {
        int n = jdbc.update("""
                UPDATE inventory SET reserved = reserved - ?, sold = sold + ?, updated_at = now()
                WHERE sale_id = ? AND reserved >= ?""", quantity, quantity, saleId, quantity);
        if (n != 1) throw new IllegalStateException("Inventory reserved count too low for sale " + saleId);
    }

    /** reserved -> available (payment failed / reservation expired) */
    public void release(long saleId, int quantity) {
        int n = jdbc.update("""
                UPDATE inventory SET reserved = reserved - ?, available = available + ?, updated_at = now()
                WHERE sale_id = ? AND reserved >= ?""", quantity, quantity, saleId, quantity);
        if (n != 1) throw new IllegalStateException("Inventory reserved count too low for sale " + saleId);
    }
}
