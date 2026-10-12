// Proves a weight change takes effect live without dropping requests.
// Drives constant load through the gateway while another process flips the canary weight
// (see scripts/publish-weight.sh); the thresholds fail the run if any request fails.
//
//   k6 run loadtest/weight-flip.js
//   # in another shell, while it runs:
//   for w in 100 0 50 0; do scripts/publish-weight.sh $w; sleep 3; done
import http from 'k6/http';
import { check } from 'k6';
import { Rate, Counter } from 'k6/metrics';

const BASE = __ENV.GATEWAY_URL || 'http://localhost:8080';
const routedCanary = new Rate('routed_canary');
const routedStable = new Counter('routed_stable');
const routedCanaryCount = new Counter('routed_canary_count');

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
  },
};

export default function () {
  const res = http.get(`${BASE}/workload/version`);
  const who = res.headers['X-Statecraft-Routed-To'];
  check(res, {
    'status is 200': (r) => r.status === 200,
    'routed header present': () => who === 'stable' || who === 'canary',
    'header agrees with backend': (r) => r.json('workloadVersion') === who,
  });
  routedCanary.add(who === 'canary');
  (who === 'canary' ? routedCanaryCount : routedStable).add(1);
}
