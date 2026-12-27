import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://traefik:8080';
const STORE_ID = __ENV.STORE_ID || 'store_k6_res';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'prod_k6_res';
const INITIAL_STOCK = Number(__ENV.STOCK || 1000);
const EVAL_USERS = Number(__ENV.EVAL_USERS || 500);
const TARGET_RPS = Number(__ENV.TARGET_RPS || 1000);
const DURATION = __ENV.DURATION || '15s';

const reservedOk = new Counter('reserved_ok');
const soldOut409 = new Counter('sold_out_409');
const shed429 = new Counter('shed_429');
const unexpectedErrors = new Counter('unexpected_errors');
const unexpectedErrorRate = new Rate('unexpected_error_rate');

export const options = {
  scenarios: {
    hot_sku_contention: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 150,
      maxVUs: 450,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<250'],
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
  return res.json();
}

export default function (data) {
  const users = data.users;
  const user = users[(__VU * 131 + __ITER) % users.length];
  const payload = JSON.stringify({
    store_id: STORE_ID,
    product_id: PRODUCT_ID,
    qty: 1,
  });

  const res = http.post(`${BASE_URL}/api/cart/reserve`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${user.token}`,
    },
    responseCallback: http.expectedStatuses(201, 409, 429),
  });

  if (res.status === 201) {
    reservedOk.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  if (res.status === 409) {
    soldOut409.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  if (res.status === 429) {
    shed429.add(1);
    const hasRetryAfter = check(res, {
      '429 includes Retry-After': (r) => Number(r.headers['Retry-After'] || r.headers['retry-after']) >= 1,
    });
    unexpectedErrorRate.add(hasRetryAfter ? 0 : 1);
    if (!hasRetryAfter) {
      unexpectedErrors.add(1);
    }
    return;
  }

  unexpectedErrors.add(1);
  unexpectedErrorRate.add(1);
}
