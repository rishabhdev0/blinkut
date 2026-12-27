import http from 'k6/http';
import crypto from 'k6/crypto';
import { check } from 'k6';
import { Counter, Rate } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://traefik:8080';
const STORE_ID = __ENV.STORE_ID || 'store_k6_chk';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'prod_k6_chk';
const INITIAL_STOCK = Number(__ENV.STOCK || 2000);
const EVAL_USERS = Number(__ENV.EVAL_USERS || 500);
const WEBHOOK_SECRET = __ENV.WEBHOOK_SECRET || 'whsec_aiopen_r2_test';

const ordersConfirmed = new Counter('orders_confirmed');
const expectedBusinessReject = new Counter('expected_409_429');
const unexpectedErrors = new Counter('unexpected_errors');
const unexpectedErrorRate = new Rate('unexpected_error_rate');

export const options = {
  scenarios: {
    checkout_saga: {
      executor: 'ramping-vus',
      startVUs: 10,
      stages: [
        { duration: '5s', target: 60 },
        { duration: '10s', target: 120 },
        { duration: '5s', target: 0 },
      ],
    },
  },
  thresholds: {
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
  const user = users[(__VU * 97 + __ITER) % users.length];
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${user.token}`,
  };

  const reserveRes = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
    { headers: authHeaders, responseCallback: http.expectedStatuses(201, 409, 429) }
  );
  if (reserveRes.status === 409 || reserveRes.status === 429) {
    expectedBusinessReject.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  if (reserveRes.status !== 201) {
    unexpectedErrors.add(1);
    unexpectedErrorRate.add(1);
    return;
  }
  const reservationId = reserveRes.json('reservation_id');

  const idemKey = `k6-chk-${__VU}-${__ITER}`;
  const checkoutRes = http.post(
    `${BASE_URL}/api/checkout`,
    JSON.stringify({ reservation_id: reservationId }),
    {
      headers: {
        ...authHeaders,
        'Idempotency-Key': idemKey,
      },
      responseCallback: http.expectedStatuses(200, 201, 409, 429),
    }
  );
  if (checkoutRes.status === 409 || checkoutRes.status === 429) {
    expectedBusinessReject.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  if (checkoutRes.status !== 200 && checkoutRes.status !== 201) {
    unexpectedErrors.add(1);
    unexpectedErrorRate.add(1);
    return;
  }
  const orderId = checkoutRes.json('id');

  const ts = Math.floor(Date.now() / 1000);
  const webhookBody = JSON.stringify({
    event_id: `evt_k6_${__VU}_${__ITER}_${ts}`,
    event_type: 'payment.succeeded',
    order_id: orderId,
    payment_id: `pay_k6_${__VU}_${__ITER}`,
    status: 'SUCCEEDED',
  });
  const sig = crypto.hmac('sha256', WEBHOOK_SECRET, `${ts}.${webhookBody}`, 'hex');
  const whRes = http.post(`${BASE_URL}/api/payments/webhook`, webhookBody, {
    headers: {
      'Content-Type': 'application/json',
      'X-Signature': `t=${ts},v1=${sig}`,
    },
  });
  if (whRes.status !== 200) {
    unexpectedErrors.add(1);
    unexpectedErrorRate.add(1);
    return;
  }

  const orderRes = http.get(`${BASE_URL}/api/orders/${orderId}`, { headers: authHeaders });
  const confirmed = check(orderRes, {
    'order confirmed': (r) => r.status === 200 && r.json('status') === 'CONFIRMED',
  });
  if (!confirmed) {
    unexpectedErrors.add(1);
    unexpectedErrorRate.add(1);
    return;
  }

  ordersConfirmed.add(1);
  unexpectedErrorRate.add(0);
}
