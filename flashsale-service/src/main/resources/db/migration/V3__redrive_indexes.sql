CREATE INDEX orders_paid_age ON orders (paid_at) WHERE status = 'PAID';
CREATE INDEX outbox_aggregate ON outbox_events (aggregate_id);
