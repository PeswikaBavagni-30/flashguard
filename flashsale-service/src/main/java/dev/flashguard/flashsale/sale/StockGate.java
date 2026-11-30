package dev.flashguard.flashsale.sale;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

/**
 * Redis fast path in front of Postgres.
 *
 * During a flash sale most requests arrive after stock is gone. One atomic Lua script checks the
 * per-user limit and takes stock tokens, so "sold out" answers cost ~1 ms of Redis and never touch
 * the database. Postgres stays the source of truth: a request that passes the gate still has to win
 * the conditional UPDATE there, and every failure after the gate gives its tokens back.
 *
 * If Redis is unavailable the gate fails OPEN (requests go straight to Postgres, which still prevents
 * overselling), trading some database load for availability.
 */
@Component
public class StockGate {

    private static final Logger log = LoggerFactory.getLogger(StockGate.class);
    private static final Duration USER_KEY_TTL = Duration.ofDays(2);

    // returns remaining stock, or -1 sold out, -2 not loaded, -3 per-user limit reached
    private static final DefaultRedisScript<Long> TAKE = new DefaultRedisScript<>("""
            local stock = tonumber(redis.call('GET', KEYS[1]) or '-1')
            if stock < 0 then return -2 end
            local qty = tonumber(ARGV[1])
            local used = tonumber(redis.call('GET', KEYS[2]) or '0')
            if used + qty > tonumber(ARGV[2]) then return -3 end
            if stock < qty then return -1 end
            redis.call('DECRBY', KEYS[1], qty)
            redis.call('INCRBY', KEYS[2], qty)
            redis.call('EXPIRE', KEYS[2], tonumber(ARGV[3]))
            return stock - qty
            """, Long.class);

    private static final DefaultRedisScript<Long> GIVE_BACK = new DefaultRedisScript<>("""
            if redis.call('EXISTS', KEYS[1]) == 1 then redis.call('INCRBY', KEYS[1], ARGV[1]) end
            local used = tonumber(redis.call('GET', KEYS[2]) or '0')
            if used > 0 then redis.call('DECRBY', KEYS[2], math.min(used, tonumber(ARGV[1]))) end
            return 1
            """, Long.class);

    public enum Decision { ALLOWED, SOLD_OUT, LIMIT_REACHED, NOT_LOADED, BYPASSED }

    private final StringRedisTemplate redis;
    private final Counter bypassed;

    public StockGate(StringRedisTemplate redis, MeterRegistry registry) {
        this.redis = redis;
        this.bypassed = Counter.builder("flashsale_stock_gate_bypassed_total")
                .description("Purchases that skipped the Redis gate because Redis was unavailable")
                .register(registry);
    }

    static String stockKey(long saleId) { return "sale:" + saleId + ":stock"; }

    static String userKey(long saleId, String userId) { return "sale:" + saleId + ":user:" + userId; }

    public Decision tryTake(long saleId, String userId, int quantity, int perUserLimit) {
        try {
            Long r = redis.execute(TAKE, List.of(stockKey(saleId), userKey(saleId, userId)),
                    String.valueOf(quantity), String.valueOf(perUserLimit), String.valueOf(USER_KEY_TTL.toSeconds()));
            if (r == null) return Decision.BYPASSED;
            if (r >= 0) return Decision.ALLOWED;
            return switch (r.intValue()) {
                case -1 -> Decision.SOLD_OUT;
                case -3 -> Decision.LIMIT_REACHED;
                default -> Decision.NOT_LOADED;
            };
        } catch (RuntimeException e) {
            bypassed.increment();
            log.warn("Redis stock gate unavailable, falling back to Postgres: {}", e.getMessage());
            return Decision.BYPASSED;
        }
    }

    /** Compensation: return tokens taken for a request that didn't end up holding stock. */
    public void giveBack(long saleId, String userId, int quantity) {
        try {
            redis.execute(GIVE_BACK, List.of(stockKey(saleId), userKey(saleId, userId)), String.valueOf(quantity));
        } catch (RuntimeException e) {
            log.warn("Could not return stock tokens to Redis (drift is reconciled by the invariant checker): {}", e.getMessage());
        }
    }

    /** Strict read for recovery: empty if the key is missing, an exception if Redis is unreachable. */
    public java.util.Optional<Integer> readStrict(long saleId) {
        String v = redis.opsForValue().get(stockKey(saleId));
        return v == null ? java.util.Optional.empty() : java.util.Optional.of(Integer.parseInt(v));
    }

    /** Atomically shift the counter (INCRBY): never overwrites decrements made concurrently. */
    public void adjust(long saleId, int delta) {
        redis.opsForValue().increment(stockKey(saleId), delta);
    }

    /** Load only if missing: a starting pod must never overwrite a counter that live traffic is using. */
    public void loadIfAbsent(long saleId, int available) {
        try {
            redis.opsForValue().setIfAbsent(stockKey(saleId), String.valueOf(available));
        } catch (RuntimeException e) {
            log.warn("Could not load stock for sale {} into Redis: {}", saleId, e.getMessage());
        }
    }

    /** (Re)load the Redis counter from the authoritative database value. */
    public void load(long saleId, int available) {
        try {
            redis.opsForValue().set(stockKey(saleId), String.valueOf(available));
        } catch (RuntimeException e) {
            log.warn("Could not load stock for sale {} into Redis: {}", saleId, e.getMessage());
        }
    }

    static String idempotencyKey(String userId, String key) { return "idem:" + userId + ":" + key; }

    /** Remembers which order a (user, Idempotency-Key) produced, so replays skip the database. */
    public void rememberOrder(String userId, String key, java.util.UUID orderId) {
        try {
            redis.opsForValue().set(idempotencyKey(userId, key), orderId.toString(), USER_KEY_TTL);
        } catch (RuntimeException e) {
            log.warn("Could not store idempotency marker (the database check still applies): {}", e.getMessage());
        }
    }

    public java.util.Optional<java.util.UUID> knownOrder(String userId, String key) {
        try {
            String v = redis.opsForValue().get(idempotencyKey(userId, key));
            return v == null ? java.util.Optional.empty() : java.util.Optional.of(java.util.UUID.fromString(v));
        } catch (RuntimeException e) {
            return java.util.Optional.empty();
        }
    }

    /** Current Redis stock counter, or null if unknown/unavailable. */
    public Integer peek(long saleId) {
        try {
            String v = redis.opsForValue().get(stockKey(saleId));
            return v == null ? null : Integer.valueOf(v);
        } catch (RuntimeException e) {
            return null;
        }
    }
}
