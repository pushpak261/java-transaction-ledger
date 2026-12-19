import http from 'k6/http';
import { check } from 'k6';

const base = __ENV.PAYSTREAM_URL || 'http://localhost:8080';
const token = __ENV.PAYSTREAM_ALICE_TOKEN;
if (!token) throw new Error('PAYSTREAM_ALICE_TOKEN is required');
export const options = {
  scenarios: { retries: { executor: 'shared-iterations', vus: 4, iterations: 200, maxDuration: '1m' } },
  thresholds: { http_req_failed: ['rate==0'], checks: ['rate==1'], http_req_duration: ['p(95)<1000'] },
};
export function setup() {
  const key = 'benchmark-' + Date.now();
  const params = { headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json', 'Idempotency-Key': key } };
  const payload = JSON.stringify({ source: 'alice', target: 'bob', amountMinor: 1 });
  const r = http.post(base + '/api/v1/transfers', payload, params);
  if (r.status !== 200) throw new Error('Unable to create simulated transfer');
  return {key, receipt: r.json('transferId')};
}
export default function (state) {
  const r = http.post(base + '/api/v1/transfers',
    JSON.stringify({ source: 'alice', target: 'bob', amountMinor: 1 }),
    {headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json', 'Idempotency-Key': state.key }});
  check(r, {'same receipt on retry': x => x.status === 200 && x.json('transferId') === state.receipt});
}
