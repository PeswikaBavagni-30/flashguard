# FlashGuard: Business-Aware Autonomous Reliability System

A reliability platform for high-concurrency systems that understands **business impact**, not just
server health. The test bed is an e-commerce **flash sale**: thousands of buyers per second compete for
limited stock. A server can look perfectly healthy while it oversells, double-confirms orders or tells
customers "sold out" while stock remains. FlashGuard is built to detect, diagnose and recover from exactly
those failures.

| Phase | Scope | Status |
|---|---|---|
| **1** | High-concurrency flash-sale backend with business invariants | ✅ **done** |
| 2 | Cloud deployment, CI/CD, Prometheus/Grafana/Loki, canary deploys with automated rollback | planned |
| 3 | LLM incident-diagnosis agent, risk-based recovery, chaos benchmark (accuracy, MTTR, false actions) | planned |

---

## Phase 1: Flash-sale service

**Stack:** Java 21 (virtual threads), Spring Boot 4, PostgreSQL 17, Redis 7, Apache Kafka 3.9 (KRaft),
Flyway, Micrometer/Prometheus, Testcontainers, k6, Docker Compose.

### Load test results
`docker compose --profile loadtest run --rm k6`: 500 units, buyers ramping to 1,500 requests/s, on one laptop:

| | |
|---|---|
| Requests | **61,760** at **~1,165 req/s** sustained |
| Errors (5xx / timeouts) | **0** |
| Purchase latency | **p50 2.8 ms · p95 16.5 ms** |
| **Oversold units** | **0** |
| Inventory counters vs. orders | **0 mismatch**, Redis drift **0** |
| Lifecycle | 345 paid, 155 held until expiry, 12 declined payments released stock that was **re-sold** (512 reservations for 500 units, never more than 500 committed) |

### How a purchase stays correct under a stampede

```
 POST /api/sales/{id}/purchase  (X-User-Id, Idempotency-Key)
        │
        ├─ 1. Redis: idempotency marker? ──────────────── yes → return the original order (200)
        ├─ 2. Redis Lua script (atomic): per-user limit + take stock token
        │        sold out / over limit ───────────────────────→ 409 in ~1 ms, no DB connection used
        │
        └─ 3. Postgres transaction (source of truth)
               pg_advisory_xact_lock(user, sale)        → per-user limit, race-free
               UPDATE inventory SET available = available - q
                      WHERE sale_id = ? AND available >= q     → the oversell guard (row lock + recheck)
               INSERT order ... UNIQUE (user_id, idempotency_key)
               INSERT outbox_event                      → same transaction as the order
        any failure after step 2 → Redis tokens are given back (compensation)
```

- **Two layers, one truth.** Redis absorbs the stampede: in the load test 98.6% of requests were answered
  "sold out" without touching Postgres. Postgres decides who actually gets stock. If Redis is down, the
  gate fails *open* and Postgres still guarantees correctness (`flashsale_stock_gate_bypassed_total`).
- **Idempotency.** A unique `(user_id, idempotency_key)` plus a Redis marker: retries and double-clicks
  return the original order and never create a second one.
- **Payments.** `RESERVED → PAYMENT_PENDING → PAID → CONFIRMED`, or `PAYMENT_FAILED` / `EXPIRED` (stock
  released). The provider is called **outside** any DB transaction, so no row locks are held during network I/O.
  Unpaid reservations expire after a TTL (`FOR UPDATE SKIP LOCKED`, safe with many instances).
- **Transactional outbox → Kafka.** Order events are committed with the state change and relayed to Kafka
  at-least-once. The fulfillment consumer is idempotent (`processed_events` + one confirmation row per order),
  so a redelivered event can never confirm an order twice.

### Business-aware monitoring (the input for Phase 3)
The invariant checker compares **inventory counters with what the orders actually hold**, every 5 s,
and exports the result to Prometheus. These catch bugs that CPU, latency and HTTP-status dashboards can't:

| Violation | Meaning | Metric |
|---|---|---|
| `OVERSOLD` | committed units > total stock | `flashsale_oversold_units` |
| `INVENTORY_MISMATCH` | reserved/sold counters ≠ orders (e.g. a buggy code path) | `flashsale_inventory_mismatch_units` |
| `STUCK_PAYMENTS` | orders stuck in `PAYMENT_PENDING` (provider hang, crash mid-payment) | `flashsale_stuck_orders{state="payment_pending"}` |
| `CONFIRMATION_LAG` | paid but not confirmed (Kafka / consumer trouble) | `flashsale_stuck_orders{state="paid_unconfirmed"}` |
| `REDIS_BEHIND` | gate shows less stock than exists: customers see "sold out" while stock remains (**lost revenue**) | `flashsale_redis_drift_units` |
| `REDIS_AHEAD` | gate shows more stock than exists (extra DB load, no oversell) | `flashsale_redis_drift_units` |

Plus `flashsale_purchase_total{outcome}`, `flashsale_payment_total{outcome}`, `flashsale_outbox_lag_seconds`,
purchase and payment-provider latency histograms, and `flashsale_business_healthy{sale}`.
Report API: `GET /api/admin/business-health` (header `X-Admin-Token`).

### Tests (real infrastructure, no mocks)
`./mvnw test` in `flashsale-service` runs 15 integration tests against **real Postgres and Redis containers
(Testcontainers) and a real Kafka broker**:
- 1,000 concurrent buyers for 100 units → exactly 100 reservations, 0 oversell, 0 drift
- one user firing 60 parallel requests with different keys → only their limit (2) granted
- 40 concurrent retries with one Idempotency-Key → one order
- payment → Kafka → `CONFIRMED`; declined payment → stock back in Postgres **and** Redis, re-sellable
- expiry releases stock; redelivered / duplicate `OrderPaid` events confirm once
- a counter-corrupting bug is detected as `INVENTORY_MISMATCH`
- HTTP contract (201 / 200 replay / 409 codes / 400 / 404 for other users' orders), Prometheus metrics

### Run it
```bash
docker compose up -d --build                       # service on http://localhost:8080
docker compose --profile loadtest run --rm k6      # stampede load test with oversell check

curl -X POST localhost:8080/api/sales -H "X-Admin-Token: admin-dev" -H "Content-Type: application/json" \
  -d '{"sku":"PHONE-1","name":"Phone","priceCents":1499900,"totalStock":100,"perUserLimit":1,"durationMinutes":30}'
curl -X POST localhost:8080/api/sales/1/purchase -H "X-User-Id: asha" -H "Idempotency-Key: k1" \
  -H "Content-Type: application/json" -d '{"quantity":1}'
curl -X POST localhost:8080/api/orders/<order-id>/pay -H "X-User-Id: asha"
curl localhost:8080/actuator/prometheus | grep flashsale_
```

| Endpoint | Purpose |
|---|---|
| `POST /api/sales` *(admin)* | create a sale (stock, per-user limit, window) |
| `GET /api/sales/{id}` | public sale status |
| `POST /api/sales/{id}/purchase` | reserve (headers `X-User-Id`, `Idempotency-Key`) → 201 new, 200 replay, 409 `SOLD_OUT` / `LIMIT_REACHED` / `SALE_NOT_ACTIVE` |
| `POST /api/orders/{id}/pay` · `GET /api/orders/{id}` | pay / view your order |
| `GET /api/admin/business-health` *(admin)* | business invariant reports |
| `/actuator/prometheus`, `/actuator/health/{liveness,readiness}` | metrics and k8s probes |

`X-User-Id` stands in for the identity an API gateway would inject after authentication (out of scope here).
