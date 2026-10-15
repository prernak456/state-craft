#!/usr/bin/env bash
# Stand-in for the control plane: publishes a canary weight update exactly the way WeightPublisher
# does, by running the same Lua script (common-lib/src/main/resources/redis/publish-canary-weight.lua).
# That atomically stamps the next version, stores the update as the current weight, and publishes it,
# so gateways order it correctly and a restarted gateway recovers it.
#
#   scripts/publish-weight.sh 25            # send 25% of traffic to the canary
#   scripts/publish-weight.sh 0 rollback    # optional reason
set -euo pipefail

weight="${1:?usage: publish-weight.sh <0-100> [reason]}"
reason="${2:-manual}"
redis_container="${REDIS_CONTAINER:-statecraft-redis}"
script="$(cd "$(dirname "$0")/.." && pwd)/common-lib/src/main/resources/redis/publish-canary-weight.lua"

if ! [[ "$weight" =~ ^[0-9]+$ ]] || (( weight > 100 )); then
  echo "weight must be an integer 0-100" >&2
  exit 1
fi

message=$(docker exec "$redis_container" redis-cli EVAL "$(cat "$script")" 2 \
  statecraft:canary-weight:version statecraft:canary-weight:current \
  "$weight" "$reason" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" statecraft:canary-weight-updates)

version=$(printf '%s' "$message" | sed -n 's/.*"version":\([0-9]*\).*/\1/p')
echo "published weight=${weight}% reason=${reason} version=${version}"
