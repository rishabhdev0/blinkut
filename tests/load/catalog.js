import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://traefik:8080';
const STORE_ID = __ENV.STORE_ID || 'store_k6_cat';
const PRODUCT_ID = __ENV.PRODUCT_ID || 'prod_k6_cat';
const TARGET_RPS = Number(__ENV.TARGET_RPS || 3000);
const DURATION = __ENV.DURATION || '20s';

const unexpectedErrors = new Counter('unexpected_errors');
const unexpectedErrorRate = new Rate('unexpected_error_rate');
const shedResponses = new Counter('shed_429_responses');

export const options = {
  scenarios: {
    catalog_reads: {
      executor: 'constant-arrival-rate',
      rate: TARGET_RPS,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: 120,
      maxVUs: 500,
    },
  },
  thresholds: {
    http_req_duration: ['p(95)<100'],
    unexpected_error_rate: ['rate<0.01'],
  },
};

export function setup() {
  const res = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      stock: 500,
      users: 10,
    }),
    { headers: { 'Content-Type': 'application/json' } }
  );
  if (res.status !== 200) {
    throw new Error(`eval/setup failed status=${res.status} body=${res.body}`);
  }
  // Warm Redis cache once before arrival-rate surge begins.
  const warm = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`);
  if (warm.status !== 200) {
    throw new Error(`catalog warmup failed status=${warm.status}`);
  }
  return { storeId: STORE_ID };
}

export default function (data) {
  const res = http.get(`${BASE_URL}/api/stores/${data.storeId}/products`, {
    responseCallback: http.expectedStatuses(200, 429),
  });
  if (res.status === 429) {
    shedResponses.add(1);
    unexpectedErrorRate.add(0);
    return;
  }
  const ok = check(res, {
    'catalog status 200': (r) => r.status === 200,
  });
  if (!ok) {
    unexpectedErrors.add(1);
    unexpectedErrorRate.add(1);
  } else {
    unexpectedErrorRate.add(0);
  }
}
