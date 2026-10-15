#!/usr/bin/env bash
# Fires N requests through the gateway and tallies which backend answered (by the workload's own
# /version body, cross-checked against the gateway's X-Statecraft-Routed-To header) and the HTTP codes.
#
#   scripts/check-split.sh        # 200 requests
#   scripts/check-split.sh 1000
set -euo pipefail

n="${1:-200}"
url="${GATEWAY_URL:-http://localhost:8080}/workload/version"

for _ in $(seq 1 "$n"); do
  curl -s -o /tmp/split-body.$$ -D /tmp/split-head.$$ -w '%{http_code}' "$url"
  printf ' %s %s\n' \
    "$(grep -io '"workloadVersion":"[a-z]*"' /tmp/split-body.$$ | cut -d'"' -f4)" \
    "$(grep -i '^x-statecraft-routed-to' /tmp/split-head.$$ | tr -d '\r' | awk '{print $2}')"
done | awk '
  { codes[$1]++; if ($2 != $3) mismatch++; body[$2]++ }
  END {
    printf "requests=%d", NR
    for (c in codes) printf "  http_%s=%d", c, codes[c]
    for (b in body)  printf "  %s=%d (%.0f%%)", b, body[b], 100*body[b]/NR
    printf "  header_vs_body_mismatch=%d\n", mismatch+0
  }'
rm -f /tmp/split-body.$$ /tmp/split-head.$$
