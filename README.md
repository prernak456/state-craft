# StateCraft

A canary-release control plane: a weighted gateway shifts traffic between a stable and a canary
workload; a leader-elected control loop watches the canary's Prometheus metrics and either
advances the rollout or triggers a saga that rolls it back, reliably, via the transactional
outbox pattern.

## Modules

| Module                    | Role                                                                                   |
|---------------------------|-----------------------------------------------------------------------------------------|
| `common-lib`               | Shared, framework-light DTOs and constants (Redis channel names, Kafka topic names, event records) used across services. |
| `gateway-service`           | Spring Cloud Gateway + Reactor Netty. A `WeightedRouting` gateway filter sends each request to the stable or the canary workload according to a live weight held in an `AtomicReference` and updated by compare-and-set from Redis (Pub/Sub plus a current-weight key). Sticky routing by user header or cookie. See Traffic router below. |
| `control-plane-service`     | Leader-elected (Redisson `RedissonRedLock`) control loop. Polls Prometheus for the canary's P99 latency and 5xx rate, advances the weight only on evidence the canary is healthy (it holds when metrics are missing or Prometheus is down), and runs a rollback saga (outbox write + Redis publish) on an SLO breach, staying halted afterwards. Also owns the deployment state machine (`com.statecraft.controlplane.deployment`) — see below. |
| `workload-service`          | The thing actually being deployed. Plain CRUD over Postgres via Flyway, run twice (`stable` on 8090, `canary` on 8091) to stand in for two versions behind the gateway. Its migrations demonstrate the expand/contract pattern. |
| `outbox-relay-service`      | Polls the `outbox_event` table control-plane-service writes to, publishes each row to Kafka, and marks it published — the half of the outbox pattern that makes the rollback event durable even if control-plane-service crashes right after committing it. |

## Package layout

Each service keeps its `*Application` class at the root package (Spring's component scan and the
`.run/` configurations depend on that) and groups everything else by layer. Tests mirror the main
packages. Dependencies only point downward: `api` → `service` → `repository` / `statemachine` /
`lock` → `domain` and `exception`.

```
control-plane-service  com.statecraft.controlplane
├── config/                 RedissonLockConfig
├── deployment/             deployment state machine (REST-driven)
│   ├── api/                DeploymentController, DeploymentApiExceptionHandler
│   ├── service/            DeploymentService
│   ├── statemachine/       DeploymentStateMachine (pure transition table)
│   ├── lock/               DeploymentLeaderElector (per-deployment fenced lock)
│   ├── domain/             Deployment, DeploymentTransition, DeploymentState
│   ├── repository/         DeploymentRepository, DeploymentTransitionRepository
│   └── exception/          the five deployment exceptions
└── canary/                 canary control loop (scheduled)
    ├── WeightDecisionEngine
    ├── leader/             LeaderElectionService (global leader)
    ├── metrics/            PrometheusClient, PromQueries, MetricSample, PrometheusQueryResponse
    ├── saga/               RollbackSagaOrchestrator
    ├── outbox/             OutboxWriter, OutboxEvent, OutboxEventRepository
    └── weight/             WeightPublisher, WeightHistory, WeightHistoryRepository

gateway-service         com.statecraft.gateway
├── routing/                WeightedRoutingGatewayFilterFactory, RoutingWeight, RoutingWeightHolder,
│                           RoutingDecider, StickyBucket, RoutingTarget, RoutingConfig
└── messaging/              WeightSynchronizer (Redis Pub/Sub + current-weight resync)

workload-service        com.statecraft.workload
└── item/{api,domain,repository}

outbox-relay-service    com.statecraft.outboxrelay
├── domain/                 OutboxEvent
├── repository/             OutboxEventRepository
└── publisher/              OutboxPollingPublisher
```

## Traffic router (Phase 2)

`gateway-service` splits traffic between a stable and a canary workload by a weight it receives from
the control plane, with no restart and no route reload.

- **Route.** `application.yml` puts the `WeightedRouting` filter on `/workload/**`
  (`WeightedRoutingGatewayFilterFactory`, order 10001, so it runs right after Spring Cloud
  Gateway resolves the route's URL and overwrites the host and port; path and query are kept).
- **State.** The live split is one immutable `RoutingWeight(percent, version, ...)` in an
  `AtomicReference` (`RoutingWeightHolder`). Request threads only read it.
- **Updates.** `WeightSynchronizer` feeds the holder from Redis Pub/Sub (the fast path, milliseconds)
  and from the current-weight key (read at startup, then every 10s, because Pub/Sub does not replay
  anything a restarting or reconnecting gateway missed). The holder applies an update with a
  `compareAndSet` loop **only if its version is strictly newer**, so a late, duplicated or
  replayed message can never move the weight backwards.
- **Versions, not timestamps.** The control plane publishes through one Lua script
  (`common-lib/src/main/resources/redis/publish-canary-weight.lua`) that, atomically, `INCR`s a
  version counter, stores the update as the current weight, and publishes it. Ordering therefore
  does not depend on any control-plane instance's clock, and a failover cannot produce an update
  that gateways reject as old. A message without a version is never accepted.
- **Choosing a side.** A request goes to the canary when its bucket (0-99) is below the weight.
  The bucket comes from the identity: the `X-User-Id` header if present, else the
  `statecraft_sticky` cookie; a request with neither is assigned a fresh session cookie. The bucket
  is a fixed hash (`StickyBucket`), identical on every gateway instance and across restarts, so a
  user stays on one side until the weight crosses their bucket, and raising the weight only ever
  moves users from stable to canary. With sticky settings blank, each request is a random draw.
- **Observability.** `/actuator/health` and `/actuator/prometheus`, plus
  `statecraft_gateway_routed_total{target}`, `statecraft_gateway_canary_weight_percent`,
  `statecraft_gateway_canary_weight_version` and
  `statecraft_gateway_weight_updates_total{result="applied|stale"}`. The response header
  `X-Statecraft-Routed-To` says which side served a request.

Run the Phase 2 definition of done (stack up, a script standing in for the control plane flips the
weight under k6 load, with no restart):

```bash
scripts/stack.sh up                 # infra + 2 workload instances + gateway
scripts/run-loadtests.sh            # 1: zero failed requests across 12 weight flips under load
                                    # 2: sticky routing, no client flips at a steady 50%
                                    # 3: publish-to-first-routed-request latency
scripts/publish-weight.sh 25        # or drive it by hand, then: scripts/check-split.sh 200
scripts/stack.sh down
```

## Deployment state machine

`control-plane-service`'s `com.statecraft.controlplane.deployment` package is the core each
deployment's lifecycle runs through: `INIT → EXPANDING → CANARY_ROUTING → PROMOTING →
CONTRACTING → COMPLETE`, with `ROLLING_BACK → ROLLED_BACK` reachable from any non-terminal state.
`ROLLED_BACK` isn't in the original state list but was added as `ROLLING_BACK`'s terminal
destination — needed for the active-deployment uniqueness guard, which excludes it alongside
`COMPLETE`.

- **`DeploymentStateMachine`** — pure logic, no Spring/persistence dependency, exhaustively unit
  tested over all 64 `(from, to)` pairs in `DeploymentStateMachineTest`.
- **`DeploymentLeaderElector`** — per-deployment lock (`statecraft:leader:lock:{deployment-id}`,
  a `RedissonFencedLock`), held only for the duration of one transition, not the deployment's whole
  lifetime, so unrelated deployments never serialize behind each other. No watchdog renewal: if a
  leader dies mid-transition, its lease simply expires and a follower takes over — proven in
  `DeploymentLeaderElectorFailoverTest`.
- **Fencing**: every transition writes through `DeploymentRepository#applyFencedTransition`, a
  conditional `UPDATE ... WHERE last_fencing_token < :token`. A zombie leader whose lease expired
  can still try to write after losing leadership; that write's token will no longer be the highest
  seen, so it updates zero rows and is rejected (`StaleFencingTokenException`) instead of silently
  corrupting state.
- **Uniqueness**: `uq_deployment_active_per_service`, a Postgres partial unique index on
  `deployment(service_id) WHERE state NOT IN ('COMPLETE', 'ROLLED_BACK')`, rejects a second
  concurrent `POST /deployments` for a service that already has one in flight — enforced by the
  database, not application-level locking (there's no deployment id to lock on before one exists).
- **Resuming after a restart**: there's no in-memory "active deployments" list to lose — every read
  goes back to Postgres, so a restarted control-plane-service just sees the same rows it left
  behind. What this scaffold does *not* include is a background driver that automatically advances
  a deployment through `EXPANDING → CANARY_ROUTING → PROMOTING → CONTRACTING` on its own (e.g. by
  watching migration status or gateway weight); only `start` (→ `EXPANDING`) and `abort` (→
  `ROLLING_BACK`) are wired to REST endpoints today, per the requested API surface. Driving the
  remaining transitions from the existing `WeightDecisionEngine`/gateway feedback loop is a natural
  next step but is a separate integration this scaffold leaves for you.
- **Replica-sync**: `RedissonLockConfig` sets `Config.setCheckLockSyncedSlaves(true)` on the
  Redisson client, so lock operations wait for synced replicas before completing — a no-op against
  the single-node Redis in `docker-compose.yml`, but takes effect once pointed at a replicated one.

REST surface: `POST /deployments {"serviceId": "..."}` → 201 (starts, advances to `EXPANDING`),
`GET /deployments/{id}` → state + full transition history, `POST /deployments/{id}/abort` → 200
(or 409/404/503 — see `DeploymentApiExceptionHandler`).

## Verification status

Last verified 2026-10-13 on macOS (Apple silicon), Docker 29.7.2, JDK 21:

- `./gradlew test`: **160 tests, 0 failures, 0 skipped**, run uncached. That includes every
  Testcontainers test against real Redis, Postgres and Kafka.
- Full local stack booted from `docker-compose.yml` (Redis, Postgres, Kafka in KRaft mode,
  Prometheus) with all five services, and all five Prometheus scrape targets `UP`.
- **Phase 2 definition of done** (`scripts/run-loadtests.sh`): 6,000 requests during 12 weight
  flips, 0 failures, p95 1.5ms, both backends served; sticky routing held for 7,400 requests across
  40 clients (0 violations); a weight change reaches the gateway in 5.2ms (p50), 7.1ms worst of 40.
- A restarted gateway recovers the current weight (60%, version 117) from Redis with no new publish.
- **Canary loop against real Prometheus metrics:** the control plane ramps 10 to 50% only while the
  canary shows healthy numbers; with no user traffic it takes the first step and then holds; with
  Prometheus stopped mid-ramp it holds at the current weight and resumes when Prometheus returns.
- **Rollback end to end:** under load with a deliberately strict P99 limit, the control plane rolled
  back, the gateway moved to 0%, Postgres holds the `weight_history` and `outbox_event` rows, the
  relay published the event to Kafka, and the control plane stayed halted afterwards, including
  after a restart.
- Two control-plane instances: exactly one holds the global leader lock; after `kill -9` of the
  leader the follower took over in 23.4s (the remaining lease).

## Prerequisites

- JDK 21 (this repo pins Gradle itself to run on a Homebrew-installed JDK 21 via
  `gradle.properties` → `org.gradle.java.home`, since the system default here is JDK 25 and this
  Gradle version doesn't yet run on it. If you're on a different machine, either install JDK 21 at
  the same Homebrew path or point that property at your own JDK 21 install.)
- Docker Desktop, running (for `docker-compose.yml` and the Testcontainers tests). Docker Engine 29
  rejects API versions below 1.40, which Testcontainers 1.20.x still sends, so the build uses
  Testcontainers 1.21.4+ (`gradle/libs.versions.toml`).
- [k6](https://k6.io) (`brew install k6`), only for `loadtest/weight-flip.js`.

## Running it locally

The quick way: `scripts/stack.sh up` starts the infrastructure, two workload instances and the
gateway (what the Phase 2 demo needs); `scripts/stack.sh up full` adds the control plane and the
outbox relay; `scripts/stack.sh status|logs <service>|down`. Logs and pids go in `.stack/`. The
steps below do the same thing by hand.

```bash
docker compose up -d          # redis, postgres, kafka, prometheus
```

Then start the four Spring Boot apps — either via the IntelliJ run configurations already checked
into `.run/` (numbered in startup order: Gateway, Control Plane, Workload x2, Outbox Relay), or:

```bash
./gradlew :control-plane-service:bootRun     # creates weight_history + outbox_event (Flyway)
./gradlew :workload-service:bootRun          # stable instance, port 8090
SPRING_PROFILES_ACTIVE=canary ./gradlew :workload-service:bootRun   # canary instance, port 8091
./gradlew :gateway-service:bootRun           # port 8080
./gradlew :outbox-relay-service:bootRun      # port 8083
```

**control-plane-service must start (or at least run its Flyway migrations) before
outbox-relay-service**, since it owns the `outbox_event` table (see Known simplifications below).

Send traffic through the gateway and watch it split:

```bash
curl -s localhost:8080/workload/version   # -> {"workloadVersion":"stable"} or "canary", randomly, per the current weight
```

`workload-service` uses its own database, `statecraft_workload` (created by
`docker/postgres/init/`), because it and `control-plane-service` both run Flyway with `V1`, `V2`, ...
migrations and would otherwise collide on one `flyway_schema_history` table. The init script only
runs on a fresh Postgres data directory: if you started Postgres before it existed, remove
`docker/data/postgres` and bring it up again.

Prometheus UI: http://localhost:9090. It scrapes each service's `/actuator/prometheus` on the host
via `host.docker.internal`, since the compose file only runs infrastructure — the Java services run
on the host, not in containers.

### Changing the canary weight by hand

`scripts/publish-weight.sh` stands in for the control plane (same channel, same JSON), and
`scripts/check-split.sh` fires requests through the gateway and tallies which backend answered.
Stop `control-plane-service` first, or its decision loop will keep overwriting your weights.

```bash
scripts/publish-weight.sh 25      # send 25% of traffic to the canary
scripts/check-split.sh 200        # requests=200 http_200=200 stable=149 (74%) canary=51 (26%) ...
k6 run loadtest/weight-flip.js    # constant load; flip weights from another shell and watch it hold
```

## Running the tests

Every module's integration tests spin up real infrastructure with Testcontainers (Redis, Postgres,
Kafka) rather than mocking it — that's what actually proves the concurrency and consistency
behavior (weight propagation over real Pub/Sub, atomic outbox writes against real Postgres,
expand/contract migrations against real DDL, end-to-end publish-and-mark against a real broker).

```bash
./gradlew test
```

## Known simplifications (v1)

- **Shared outbox table across two services.** `control-plane-service` and `outbox-relay-service`
  both connect to the same Postgres database and the same `outbox_event` table — the former owns
  the Flyway migration, the latter only reads/updates it (`spring.flyway.enabled=false` there).
  This keeps the outbox pattern's plumbing simple for v1; a production setup would more likely
  co-locate the relay with its producer or split the schema per service with a proper contract.
- **Single-node RedissonRedLock.** `LeaderElectionService` wraps one Redis instance's lock in a
  `RedissonRedLock`. That gives you the same API and lease-renewal behavior you'd use in
  production, but real Redlock fault-tolerance needs `RLock`s from independent Redis
  nodes/sentinels — trivial to add once you have more than one Redis to point at. See
  [LeaderElectionService.java](control-plane-service/src/main/java/com/statecraft/controlplane/canary/leader/LeaderElectionService.java).
- **`workload-service`'s expand/contract migrations are a schema-tooling demo, not a live
  dual-version simulation.** The app always maps to the final (`display_name`) column; switching
  the `expand-only` Spring profile changes which Flyway locations run, showing the phase gating
  itself (proven in `ExpandContractMigrationTest`), but doesn't simulate an old app instance still
  reading the pre-migration column concurrently.
- **Prometheus scrape target discovery is static.** `docker/prometheus/prometheus.yml` hardcodes
  `host.docker.internal:<port>` for each service. Fine for local dev; swap for service discovery
  (or move everything into containers/Kubernetes) beyond v1.
- **Redis is the source of truth for the weight, and it is not persisted.** The version counter and
  the current weight live in Redis. If Redis loses its data (the compose container is recreated,
  `FLUSHALL`), versions restart at 1 while running gateways still hold a higher one, so they ignore
  new updates (visible as `statecraft_gateway_weight_updates_total{result="stale"}` climbing). Restart
  the gateways, or turn on Redis persistence, if that happens.
- **The sticky header is client-supplied.** `X-User-Id` is a stickiness hint, not a security
  boundary: a client can choose its own side by varying it.
- **The canary decision loop is a simple ramp.** It advances a fixed step per tick while P99 and the
  5xx rate stay under fixed limits, and does not yet apply minimum sample sizes or comparison against
  stable. It does fail closed (holds without evidence) and keeps watching at the target weight.
- **Gateway weight needs Redis to start.** The Redisson client connects eagerly, so a gateway cannot
  start while Redis is down. Once running, it keeps routing with the last weight it holds.

