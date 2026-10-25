#!/usr/bin/env bash
# Stand-in for the control plane: publishes a canary weight update exactly the way WeightPublisher
# does, by running the same Lua script (common-lib/src/main/resources/redis/publish-canary-weight.lua).
# That atomically stamps the next version, stores the update as the current weight, and publishes it,
# so gateways order it correctly and a restarted gateway recovers it. The weight protocol is scoped
# per deployment (Phase 3); this defaults to "workload-service", the one route the local stack configures.
#
#   scripts/publish-weight.sh 25                           # send 25% of workload-service's traffic to the canary
#   scripts/publish-weight.sh 0 rollback                    # optional reason
#   scripts/publish-weight.sh 25 manual search-service      # optional deployment id
set -euo pipefail

weight="${1:?usage: publish-weight.sh <0-100> [reason] [deployment-id]}"
reason="${2:-manual}"
deployment_id="${3:-workload-service}"
redis_container="${REDIS_CONTAINER:-statecraft-redis}"
script="$(cd "$(dirname "$0")/.." && pwd)/common-lib/src/main/resources/redis/publish-canary-weight.lua"

if ! [[ "$weight" =~ ^[0-9]+$ ]] || (( weight > 100 )); then
  echo "weight must be an integer 0-100" >&2
  exit 1
fi

message=$(docker exec "$redis_container" redis-cli EVAL "$(cat "$script")" 2 \
  "statecraft:canary-weight:version:${deployment_id}" "statecraft:canary-weight:current:${deployment_id}" \
  "$deployment_id" "$weight" "$reason" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "statecraft:canary-weight-updates:${deployment_id}")

version=$(printf '%s' "$message" | sed -n 's/.*"version":\([0-9]*\).*/\1/p')
echo "published deployment=${deployment_id} weight=${weight}% reason=${reason} version=${version}"
