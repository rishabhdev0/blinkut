import http from 'k6/http';
import crypto from 'k6/crypto';
import { check } from 'k6';
import { Counter, Rate } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://traefik:8080';
const STORE_ID = __ENV.STORE_ID || 'store_k6_flash';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'prod_k6_flash';
const INITIAL_STOCK = Number(__ENV.STOCK || 2500);
const EVAL_USERS = Number(__ENV.EVAL_USERS || 600);
const WEBHOOK_SECRET = __ENV.WEBHOOK_SECRET || 'whsec_aiopen_r2_test';
const CATALOG_RPS = Number(__ENV.CATALOG_RPS || 2400);
const BUYER_RPS = Number(__ENV.BUYER_RPS || 600);
const DURATION = __ENV.DURATION || '20s';

const catalogOk = new Counter('flash_catalog_ok');
const reservedOk = new Counter('flash_reserved_ok');
const soldOut409 = new Counter('flash_sold_out_409');
const shed429 = new Counter('flash_shed_429');
const confirmedOk = new Counter('flash_confirmed_ok');
const unexpectedErrors = new Counter('unexpected_errors');
const unexpectedErrorRate = new Rate('unexpected_error_rate');

export const options = {
  scenarios: {
    browse_catalog: {
      executor: 'constant-arrival-rate',
      exec: 'browseCatalog',
      rate: CATALOG_RPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 100,
      maxVUs: 400,
    },
    flash_buyers: {
      executor: 'constant-arrival-rate',
      exec: 'reserveAndCheckout',
      rate: BUYER_RPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 120,
      maxVUs: 450,
    },
  },
  thresholds: {
    'http_req_duration{scenario:browse_catalog}': ['p(95)<100'],
    unexpected_error_rate: ['rate<0.01'],
  },
};

export function setup() {
  const res = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      stock: INITIAL_STOCK,
      users: EVAL_USERS,
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  if (res.status !== 200) {
    throw new Error(`eval/setup failed status=${res.status} body=${res.body}`);
  }
  const warm = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`);
  if (warm.status !== 200) {
    throw new Error(`catalog warmup failed status=${warm.status}`);
  }
  return res.json();
}

export function browseCatalog() {
  const res = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`, {
    responseCallback: http.expectedStatuses(200, 429),
  });
  if (res.status === 429) {
    shed429.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  if (res.status === 200) {
    catalogOk.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  unexpectedErrors.add(1);
  unexpectedErrorRate.add(1);
}

export function reserveAndCheckout(data) {
  const users = data.users;
  const user = users[(__VU * 179 + __ITER) % users.length];
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${user.token}`,
  };

  const rRes = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
    { headers: authHeaders, responseCallback: http.expectedStatuses(201, 409, 429) }
  );
  if (rRes.status === 409) {
    soldOut409.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  if (rRes.status === 429) {
    shed429.add(1);
    unexpectedErrorRate.add(Number(rRes.headers['Retry-After'] || rRes.headers['retry-after']) >= 1 ? 0 : 1);
    return;
  }
  if (rRes.status !== 201) {
    unexpectedErrors.add(1);
    unexpectedErrorRate.add(1);
    return;
  }
  reservedOk.add(1);

  const reservationId = rRes.json('reservation_id');
  const chkRes = http.post(
    `${BASE_URL}/api/checkout`,
    JSON.stringify({ reservation_id: reservationId }),
    {
      headers: { ...authHeaders, 'Idempotency-Key': `k6-flash-${__VU}-${__ITER}` },
      responseCallback: http.expectedStatuses(200, 201, 409, 429),
    }
  );
  if (chkRes.status === 409 || chkRes.status === 429) {
    shed429.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  if (chkRes.status !== 200 && chkRes.status !== 201) {
    unexpectedErrors.add(1);
    unexpectedErrorRate.add(1);
    return;
  }

  const orderId = chkRes.json('id');
  const ts = Math.floor(Date.now() / 1000);
  const whBody = JSON.stringify({
    event_id: `evt_flash_${__VU}_${__ITER}_${ts}`,
    event_type: 'payment.succeeded',
    order_id: orderId,
    payment_id: `pay_flash_${__VU}_${__ITER}`,
    status: 'SUCCEEDED',
  });
  const sig = crypto.hmac('sha256', WEBHOOK_SECRET, `${ts}.${whBody}`, 'hex');
  const whRes = http.post(`${BASE_URL}/api/payments/webhook`, whBody, {
    headers: {
      'Content-Type': 'application/json',
      'X-Signature': `t=${ts},v1=${sig}`,
    },
  });
  const ok = check(whRes, { 'webhook 200': (r) => r.status === 200 });
  if (ok) {
    confirmedOk.add(1);
    unexpectedErrorRate.add(0);
  } else {
    unexpectedErrors.add(1);
    unexpectedErrorRate.add(1);
  }
}
