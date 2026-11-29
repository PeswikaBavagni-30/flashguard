// Flash-sale stampede: thousands of buyers per second compete for limited stock.
//   docker compose --profile loadtest run --rm k6
//
// Pass criteria: zero oversold units, counters == orders, purchase p95 < 300 ms, no 5xx.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import { uuidv4 } from 'https://jslib.k6.io/k6-utils/1.4.0/index.js';

const BASE = __ENV.BASE_URL || 'http://localhost:8080';
const ADMIN = { 'X-Admin-Token': __ENV.ADMIN_TOKEN || 'admin-dev', 'Content-Type': 'application/json' };
const STOCK = Number(__ENV.STOCK || 500);
const PEAK_RPS = Number(__ENV.PEAK_RPS || 1500);

const reserved = new Counter('purchases_reserved');
const soldOut = new Counter('purchases_sold_out');
const paid = new Counter('payments_succeeded');
const payFailed = new Counter('payments_declined');
const purchaseLatency = new Trend('purchase_latency', true);

// 409 (sold out / limit) is a correct answer during a flash sale, not an error
http.setResponseCallback(http.expectedStatuses(200, 201, 409));

export const options = {
  scenarios: {
    stampede: {
      executor: 'ramping-arrival-rate',
      startRate: 200,
      timeUnit: '1s',
      preAllocatedVUs: 300,
      maxVUs: 2000,
      stages: [
        { target: PEAK_RPS, duration: '10s' },  // doors open
        { target: PEAK_RPS, duration: '30s' },  // peak
        { target: 100, duration: '10s' },       // stragglers
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],         // no 5xx / timeouts
    purchase_latency: ['p(95)<300'],
    oversold_units: ['max<1'],               // THE business guarantee
    inventory_mismatch_units: ['max<1'],
  },
};

const oversold = new Trend('oversold_units');
const mismatch = new Trend('inventory_mismatch_units');

export function setup() {
  const res = http.post(`${BASE}/api/sales`, JSON.stringify({
    sku: `LOAD-${Date.now()}`, name: 'Flash phone', priceCents: 1499900,
    totalStock: STOCK, perUserLimit: 1, durationMinutes: 30,
  }), { headers: ADMIN });
  check(res, { 'sale created': (r) => r.status === 201 });
  return { saleId: res.json('id') };
}

export default function ({ saleId }) {
  const user = `user-${__VU}-${__ITER}-${Math.floor(Math.random() * 1e9)}`;
  const res = http.post(`${BASE}/api/sales/${saleId}/purchase`, JSON.stringify({ quantity: 1 }), {
    headers: { 'Content-Type': 'application/json', 'X-User-Id': user, 'Idempotency-Key': uuidv4() },
    tags: { name: 'purchase' },
  });
  purchaseLatency.add(res.timings.duration);

  if (res.status === 201) {
    reserved.add(1);
    if (Math.random() < 0.7) {               // most winners pay, some abandon (reservation expires)
      const pay = http.post(`${BASE}/api/orders/${res.json('id')}/pay`, null, {
        headers: { 'X-User-Id': user }, tags: { name: 'pay' },
      });
      if (pay.json('status') === 'PAID') paid.add(1); else payFailed.add(1);
    }
  } else if (res.status === 409 && res.json('code') === 'SOLD_OUT') {
    soldOut.add(1);
  }
}

export function teardown({ saleId }) {
  sleep(3); // let the outbox relay and invariant checker catch up
  const report = http.post(`${BASE}/api/admin/business-health/${saleId}/check`, null, { headers: ADMIN }).json();
  oversold.add(report.oversoldUnits);
  mismatch.add(report.inventoryMismatchUnits);
  console.log(`BUSINESS REPORT sale=${saleId} total=${report.total} available=${report.available} ` +
    `reserved=${report.reservedCounter} sold=${report.soldCounter} ordersHeld=${report.unitsHeldByOrders} ` +
    `ordersSold=${report.unitsSoldByOrders} oversold=${report.oversoldUnits} mismatch=${report.inventoryMismatchUnits} ` +
    `redisDrift=${report.redisDrift} violations=${JSON.stringify(report.violations)}`);
}
