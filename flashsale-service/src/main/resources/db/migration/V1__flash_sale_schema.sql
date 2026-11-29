-- Flash-sale core schema.
-- Inventory counters are guarded by CHECK constraints so the database itself refuses any
-- update that would make stock negative or break available + reserved + sold = total.
-- Whether those counters match the ORDERS (the business truth) is verified separately by
-- the invariant checker, because a bug can keep counters self-consistent and still oversell.

CREATE TABLE products (
    id          BIGSERIAL PRIMARY KEY,
    sku         TEXT        NOT NULL UNIQUE,
    name        TEXT        NOT NULL,
    price_cents BIGINT      NOT NULL CHECK (price_cents > 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE flash_sales (
    id             BIGSERIAL PRIMARY KEY,
    product_id     BIGINT      NOT NULL REFERENCES products (id),
    total_stock    INT         NOT NULL CHECK (total_stock > 0),
    per_user_limit INT         NOT NULL DEFAULT 1 CHECK (per_user_limit > 0),
    starts_at      TIMESTAMPTZ NOT NULL,
    ends_at        TIMESTAMPTZ NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (ends_at > starts_at)
);

CREATE TABLE inventory (
    sale_id    BIGINT PRIMARY KEY REFERENCES flash_sales (id),
    total      INT         NOT NULL,
    available  INT         NOT NULL CHECK (available >= 0),
    reserved   INT         NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    sold       INT         NOT NULL DEFAULT 0 CHECK (sold >= 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT inventory_conserved CHECK (available + reserved + sold = total)
);

CREATE TABLE orders (
    id              UUID PRIMARY KEY,
    sale_id         BIGINT      NOT NULL REFERENCES flash_sales (id),
    user_id         TEXT        NOT NULL,
    quantity        INT         NOT NULL CHECK (quantity > 0),
    amount_cents    BIGINT      NOT NULL CHECK (amount_cents > 0),
    status          TEXT        NOT NULL CHECK (status IN
        ('RESERVED', 'PAYMENT_PENDING', 'PAID', 'CONFIRMED', 'PAYMENT_FAILED', 'EXPIRED')),
    idempotency_key TEXT        NOT NULL,
    payment_ref     TEXT,
    failure_reason  TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    paid_at         TIMESTAMPTZ,
    -- a retried request with the same key can never create a second order
    CONSTRAINT orders_idempotency UNIQUE (user_id, idempotency_key)
);
CREATE INDEX orders_sale_status ON orders (sale_id, status);
CREATE INDEX orders_user_sale ON orders (user_id, sale_id);
CREATE INDEX orders_reserved_age ON orders (created_at) WHERE status = 'RESERVED';

-- Transactional outbox: events are written in the same transaction as the state change,
-- then relayed to Kafka. No lost events, no events for rolled-back changes.
CREATE TABLE outbox_events (
    id           BIGSERIAL PRIMARY KEY,
    event_id     UUID        NOT NULL UNIQUE,
    aggregate_id UUID        NOT NULL,
    event_type   TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox_events (id) WHERE published_at IS NULL;

-- Consumer-side idempotency: Kafka delivers at-least-once, so every event is applied once.
CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    consumer     TEXT        NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per order confirmation sent to the customer (duplicates are a business incident).
CREATE TABLE order_confirmations (
    order_id     UUID PRIMARY KEY REFERENCES orders (id),
    confirmed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
