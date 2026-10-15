// Proves sticky routing: while the weight holds, no client flips between stable and canary.
// Even-numbered VUs identify themselves with an X-User-Id header; odd ones send nothing and rely on
// the session cookie the gateway hands out (k6 keeps a cookie jar per VU).
//
// Needs a weight strictly between 0 and 100 so both sides exist (scripts/run-loadtests.sh sets 50):
//   scripts/publish-weight.sh 50 && k6 run loadtest/sticky.js
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE = __ENV.GATEWAY_URL || 'http://localhost:8080';
const violations = new Counter('sticky_violations');
const stableClients = new Counter('requests_on_stable');
const canaryClients = new Counter('requests_on_canary');

export const options = {
  // k6 empties each VU's cookie jar after every iteration by default; a client that keeps its session
  // cookie across requests is exactly what this test needs to model.
  noCookiesReset: true,
  scenarios: {
    clients: { executor: 'constant-vus', vus: 40, duration: __ENV.DURATION || '10s' },
  },
  thresholds: {
    http_req_failed: ['rate==0'],
    checks: ['rate==1'],
    sticky_violations: ['count==0'],
    requests_on_stable: ['count>0'],
    requests_on_canary: ['count>0'],
  },
};

let firstSeen = null; // module state is per VU, so this is "the side this client started on"

export default function () {
  const headers = __VU % 2 === 0 ? { 'X-User-Id': `sticky-user-${__VU}` } : {};
  const res = http.get(`${BASE}/workload/version`, { headers });
  const who = res.headers['X-Statecraft-Routed-To'];
  check(res, { 'status is 200': (r) => r.status === 200 });

  if (firstSeen === null) {
    firstSeen = who;
  }
  violations.add(who !== firstSeen);
  (who === 'canary' ? canaryClients : stableClients).add(1);
  sleep(0.05);
}
