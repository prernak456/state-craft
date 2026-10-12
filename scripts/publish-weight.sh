#!/usr/bin/env bash
# Stand-in for the control plane: publishes a canary weight update on the same Redis Pub/Sub
# channel and JSON shape that WeightPublisher uses, so gateway-service reacts exactly as it would
# to a real decision.
#
#   scripts/publish-weight.sh 25            # send 25% of traffic to the canary
#   scripts/publish-weight.sh 0 rollback    # optional reason
set -euo pipefail

weight="${1:?usage: publish-weight.sh <0-100> [reason]}"
reason="${2:-manual}"
channel="${WEIGHT_CHANNEL:-statecraft:canary-weight-updates}"
redis_container="${REDIS_CONTAINER:-statecraft-redis}"

if ! [[ "$weight" =~ ^[0-9]+$ ]] || (( weight > 100 )); then
  echo "weight must be an integer 0-100" >&2
  exit 1
fi

payload=$(printf '{"canaryWeightPercent":%d,"reason":"%s","issuedAt":"%s"}' \
  "$weight" "$reason" "$(date -u +%Y-%m-%dT%H:%M:%SZ)")

receivers=$(docker exec "$redis_container" redis-cli PUBLISH "$channel" "$payload")
echo "published weight=${weight}% reason=${reason} -> ${receivers} subscriber(s)"
