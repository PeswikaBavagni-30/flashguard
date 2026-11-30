-- The simulated payment provider's own ledger (a real provider keeps this on its side).
CREATE TABLE simulated_provider_charges (
    order_id   uuid PRIMARY KEY,
    success    boolean NOT NULL,
    reference  text,
    charged_at timestamptz NOT NULL DEFAULT now()
);
-- reconciliation scans
CREATE INDEX orders_payment_pending_age ON orders (updated_at) WHERE status = 'PAYMENT_PENDING';
