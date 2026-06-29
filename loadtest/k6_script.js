import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  stages: [
    { duration: '30s', target: 500 },
    { duration: '1m', target: 1500 },
    { duration: '2m', target: 1500 },
    { duration: '30s', target: 0 },
  ],
  thresholds: {
    http_req_duration: ['p(95)<500'],
    http_req_failed: ['rate<0.01'],
  },
};

const TARGET_URL = __ENV.TARGET_URL || 'http://localhost:8080';

export default function () {
  const payload = JSON.stringify({
    url: 'https://httpbin.org/post',
    payload: {
      event: 'order.created',
      order_id: Math.random().toString(36).substring(7),
      amount: Math.floor(Math.random() * 10000) / 100,
      timestamp: new Date().toISOString(),
    },
  });

  const params = {
    headers: { 'Content-Type': 'application/json' },
  };

  const res = http.post(`${TARGET_URL}/webhooks`, payload, params);

  check(res, {
    'status is 202': (r) => r.status === 202,
  });

  sleep(0.001);
}
