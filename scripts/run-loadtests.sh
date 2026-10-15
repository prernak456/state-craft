#!/usr/bin/env bash
# Phase 2 definition of done in one command, with the stack up: flip the canary weight while k6
# drives load (zero failed requests, both sides served), prove sticky routing, and measure how fast a
# flip lands. Exits non-zero if any of the three fails. Needs k6 (brew install k6), python3, and the stack (scripts/stack.sh up).
set -euo pipefail
cd "$(dirname "$0")/.."

gateway="${GATEWAY_URL:-http://localhost:8080}"
curl -sf "$gateway/actuator/health" >/dev/null || { echo "gateway is not up at $gateway (run scripts/stack.sh up)" >&2; exit 1; }

status=0

echo "== 1/3 zero dropped requests while the weight flips =="
scripts/publish-weight.sh 0 loadtest >/dev/null
DURATION=20s k6 run --quiet loadtest/weight-flip.js &
k6_pid=$!
sleep 2
for round in 1 2; do
  for weight in 100 0 50 0 25 75; do
    scripts/publish-weight.sh "$weight" loadtest | sed 's/^/   /'
    sleep 1.4
  done
done
wait "$k6_pid" || status=1

echo
echo "== 2/3 sticky routing at a steady 50% =="
scripts/publish-weight.sh 50 loadtest >/dev/null
sleep 0.5
DURATION=10s k6 run --quiet loadtest/sticky.js || status=1

echo
echo "== 3/3 a weight change takes effect within milliseconds =="
python3 loadtest/propagation.py 40 || status=1

scripts/publish-weight.sh 0 loadtest-done >/dev/null
echo
[ "$status" -eq 0 ] && echo "ALL LOAD TESTS PASSED" || echo "LOAD TEST FAILURE (see thresholds above)"
exit "$status"
