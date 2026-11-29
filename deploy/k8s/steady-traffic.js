// Always-on shopper traffic inside the cluster, so canary analysis has live evidence to judge.
// One long sale with plenty of stock; most buyers pay (the simulated provider declines ~5%).
import http from 'k6/http';

const BASE = __ENV.BASE_URL || 'http://flashsale:8080';
const ADMIN = { 'X-Admin-Token': __ENV.ADMIN_TOKEN, 'Content-Type': 'application/json' };
const RATE = Number(__ENV.RATE || 30);

http.setResponseCallback(http.expectedStatuses(200, 201, 409));

export const options = {
  scenarios: {
    shoppers: {
      executor: 'constant-arrival-rate',
      rate: RATE, timeUnit: '1s', duration: '720h',
      preAllocatedVUs: 50, maxVUs: 300,
    },
  },
};

export function setup() {
  const res = http.post(`${BASE}/api/sales`, JSON.stringify({
    sku: `STEADY-${Date.now()}`, name: 'Always-on sale', priceCents: 99900,
    totalStock: 1000000, perUserLimit: 1, durationMinutes: 43200,
  }), { headers: ADMIN });
  if (res.status !== 201) throw new Error(`could not create sale: ${res.status} ${res.body}`);
  return { saleId: res.json('id') };
}

export default function ({ saleId }) {
  const user = `shopper-${__VU}-${__ITER}-${Math.floor(Math.random() * 1e9)}`;
  const res = http.post(`${BASE}/api/sales/${saleId}/purchase`, JSON.stringify({ quantity: 1 }), {
    headers: { 'Content-Type': 'application/json', 'X-User-Id': user, 'Idempotency-Key': `${user}-k` },
    tags: { name: 'purchase' },
  });
  if (res.status === 201 && Math.random() < 0.9) {
    http.post(`${BASE}/api/orders/${res.json('id')}/pay`, null, { headers: { 'X-User-Id': user }, tags: { name: 'pay' } });
  }
}
