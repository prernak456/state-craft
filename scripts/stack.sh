#!/usr/bin/env bash
# Start and stop the local stack. Services run as jars on the host (so Prometheus in Docker reaches
# them via host.docker.internal); logs and pids live in .stack/.
#
#   scripts/stack.sh up          # core: infra + 2 workload instances + gateway  (Phase 2 demo)
#   scripts/stack.sh up full     # core + control-plane + outbox-relay
#   scripts/stack.sh status
#   scripts/stack.sh logs gateway
#   scripts/stack.sh down
#
# CONTROL_PLANE_ARGS="--statecraft.canary.p99-threshold-ms=0.01"  adds arguments to control-plane.
# The control plane's decision loop publishes weights itself, so `core` leaves it out: it would
# overwrite the weights you set by hand with scripts/publish-weight.sh.
set -euo pipefail
cd "$(dirname "$0")/.."

state=.stack
mkdir -p "$state/logs" "$state/pids"
java_home="${JAVA_21_HOME:-$(sed -n 's/^org.gradle.java.home=//p' gradle.properties)}"
java="$java_home/bin/java"

# name:module:port:extra-args
core_services=(
  "workload-stable:workload-service:8090:"
  "workload-canary:workload-service:8091:--spring.profiles.active=canary"
  "gateway:gateway-service:8080:"
)
full_services=(
  "control-plane:control-plane-service:8082:${CONTROL_PLANE_ARGS:-}"
  "outbox-relay:outbox-relay-service:8083:"
)

is_running() { [ -f "$state/pids/$1.pid" ] && kill -0 "$(cat "$state/pids/$1.pid")" 2>/dev/null; }

start_service() {
  local name=$1 module=$2 port=$3 args=$4
  if is_running "$name"; then echo "  $name already running"; return; fi
  # shellcheck disable=SC2086
  nohup "$java" -jar "$module/build/libs/$module-0.1.0-SNAPSHOT.jar" $args > "$state/logs/$name.log" 2>&1 &
  echo $! > "$state/pids/$name.pid"
  for _ in $(seq 1 60); do
    curl -sf "localhost:$port/actuator/health" >/dev/null && { echo "  $name up on :$port"; return; }
    is_running "$name" || { echo "  $name EXITED, see $state/logs/$name.log" >&2; tail -5 "$state/logs/$name.log" >&2; return 1; }
    sleep 2
  done
  echo "  $name did not become healthy in 120s, see $state/logs/$name.log" >&2
  return 1
}

cmd="${1:-}"
case "$cmd" in
  up)
    mode="${2:-core}"
    echo "infrastructure"
    docker compose up -d
    for _ in $(seq 1 30); do
      [ "$(docker inspect -f '{{.State.Health.Status}}' statecraft-postgres 2>/dev/null)" = healthy ] && break
      sleep 2
    done
    echo "building jars"
    ./gradlew bootJar --console=plain -q
    echo "services"
    services=("${core_services[@]}")
    [ "$mode" = full ] && services=("${core_services[@]}" "${full_services[@]}")
    # control-plane before outbox-relay: it owns (and migrates) the outbox table the relay reads
    for spec in "${services[@]}"; do IFS=: read -r name module port args <<<"$spec"; start_service "$name" "$module" "$port" "$args"; done
    ;;
  down)
    for pidfile in "$state"/pids/*.pid; do
      [ -e "$pidfile" ] || continue
      name=$(basename "$pidfile" .pid)
      is_running "$name" && kill "$(cat "$pidfile")" && echo "  stopped $name"
      rm -f "$pidfile"
    done
    docker compose down
    ;;
  status)
    for spec in "${core_services[@]}" "${full_services[@]}"; do
      IFS=: read -r name _ port _ <<<"$spec"
      is_running "$name" && echo "  $name  running (:$port)" || echo "  $name  stopped"
    done
    docker compose ps --format '  {{.Name}}  {{.Status}}'
    ;;
  logs)
    tail -f "$state/logs/${2:?usage: stack.sh logs <service>}.log"
    ;;
  *)
    sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
