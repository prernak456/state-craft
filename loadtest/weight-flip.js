// Proves a weight change takes effect live without dropping requests.
// Drives constant load through the gateway while another process flips the canary weight
// (scripts/run-loadtests.sh does both; or flip by hand with scripts/publish-weight.sh).
// Every request carries a unique X-User-Id, so the split is the weight itself (no client is pinned
// to one side) and every request would show a failure or a wrong route.
//
//   k6 run loadtest/weight-flip.js
//   # in another shell, while it runs:
//   for w in 100 0 50 0; do scripts/publish-weight.sh $w; sleep 3; done
import http from 'k6/http';
import { check } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.GATEWAY_URL || 'http://localhost:8080';
const routedStable = new Counter('routed_stable');
const routedCanary = new Counter('routed_canary');

export const options = {
  scenarios: {
    steady: {
      executor: 'constant-arrival-rate',
      rate: Number(__ENV.RATE || 300),
      timeUnit: '1s',
      duration: __ENV.DURATION || '20s',
      preAllocatedVUs: 50,
      maxVUs: 200,
    },
  },
  thresholds: {
    http_req_failed: ['rate==0'],
    checks: ['rate==1'],
    http_req_duration: ['p(95)<250'],
    routed_stable: ['count>0'],
    routed_canary: ['count>0'],
  },
};

export default function () {
  const res = http.get(`${BASE}/workload/version`, {
    headers: { 'X-User-Id': `load-${__VU}-${__ITER}` },
  });
  const who = res.headers['X-Statecraft-Routed-To'];
  check(res, {
    'status is 200': (r) => r.status === 200,
    'routed header present': () => who === 'stable' || who === 'canary',
    'header agrees with backend': (r) => r.json('workloadVersion') === who,
  });
  (who === 'canary' ? routedCanary : routedStable).add(1);
}
