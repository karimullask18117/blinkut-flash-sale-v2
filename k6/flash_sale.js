import http from 'k6/http';
import { check, fail } from 'k6';
import { Counter, Rate } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8002';
const INTERNAL_URL = __ENV.INTERNAL_URL || BASE_URL;
const SERVICE_TOKEN = __ENV.SERVICE_TOKEN || 'dev-service-token';
const STORE_ID = 'store-load';
const PRODUCT_ID = 'prod-load';
const STOCK = 100;
const USER_COUNT = 500;

const unexpectedError = new Rate('unexpected_error');
const oversellCount = new Counter('oversell_count');

export const options = {
  scenarios: {
    flash_drop: {
      executor: 'constant-arrival-rate',
      rate: 1000,
      timeUnit: '1s',
      duration: '15s',
      preAllocatedVUs: 500,
      maxVUs: 1000,
    },
  },
  thresholds: {
    unexpected_error: ['rate<0.01'],
    oversell_count: ['count==0'],
  },
};

export function setup() {
  const users = Array.from({ length: USER_COUNT }, (_, i) => `load-u-${i}`);
  const res = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      stock: STOCK,
      users,
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  check(res, { 'setup succeeded': (r) => r.status === 200 });
  return { tokens: res.json('users').map((u) => u.token) };
}

export default function (data) {
  const token = data.tokens[(__VU - 1) % data.tokens.length];
  const res = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
    {
      headers: {
        'Content-Type': 'application/json',
        'Authorization': `Bearer ${token}`,
        'X-Correlation-ID': `k6-${__VU}-${__ITER}`,
      },
    }
  );
  check(res, {
    'valid status (200/409/429)': (r) => [200, 409, 429].includes(r.status),
  });
  unexpectedError.add(![200, 409, 429].includes(res.status));
}

export function teardown(data) {
  const res = http.get(`${INTERNAL_URL}/internal/inventory/${STORE_ID}/${PRODUCT_ID}`, {
    headers: { Authorization: `Bearer ${SERVICE_TOKEN}` },
  });
  if (res.status !== 200) {
    fail(`inventory verification failed with status ${res.status}`);
  }
  const body = res.json();
  const oversell = Math.max(0, body.reserved - STOCK);
  oversellCount.add(oversell);
  if (oversell > 0) {
    fail(`oversell detected: reserved=${body.reserved}, stock=${STOCK}`);
  }
}

export function handleSummary(data) {
  const report = {
    rps: data.metrics.http_reqs.values.rate,
    p95_ms: data.metrics.http_req_duration.values['p(95)'],
    error_rate: data.metrics.unexpected_error.values.rate,
    oversell_count: data.metrics.oversell_count.values.count,
  };
  return {
    stdout: JSON.stringify(report, null, 2),
    'load-test-summary.json': JSON.stringify(report, null, 2),
  };
}
