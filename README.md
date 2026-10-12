# StateCraft

A canary-release control plane: a weighted gateway shifts traffic between a stable and a canary
workload; a leader-elected control loop watches the canary's Prometheus metrics and either
advances the rollout or triggers a saga that rolls it back, reliably, via the transactional
outbox pattern.

## Modules

| Module                    | Role                                                                                   |
|---------------------------|-----------------------------------------------------------------------------------------|
| `common-lib`               | Shared, framework-light DTOs and constants (Redis channel names, Kafka topic names, event records) used across services. |
| `gateway-service`           | Spring Cloud Gateway + Reactor Netty. A custom `GlobalFilter` reads a live canary weight from an `AtomicInteger` and rewrites each request's target host between the stable and canary workload. The weight itself is pushed in over Redis Pub/Sub — no restart needed to change the split. |
| `control-plane-service`     | Leader-elected (Redisson `RedissonRedLock`) control loop. Polls Prometheus for the canary's P99 latency and 5xx rate, advances the weight while healthy, and runs a rollback saga (outbox write + Redis publish) on an SLO breach. Also owns the deployment state machine (`com.statecraft.controlplane.deployment`) — see below. |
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
    ├── metrics/            PrometheusClient, PromQueries, PrometheusQueryResponse
    ├── saga/               RollbackSagaOrchestrator
    ├── outbox/             OutboxWriter, OutboxEvent, OutboxEventRepository
    └── weight/             WeightPublisher, WeightHistory, WeightHistoryRepository

gateway-service         com.statecraft.gateway
├── routing/                WeightedRoutingGlobalFilter, CanaryWeightHolder
└── messaging/              WeightSubscriber (Redis Pub/Sub)

workload-service        com.statecraft.workload
└── item/{api,domain,repository}

outbox-relay-service    com.statecraft.outboxrelay
├── domain/                 OutboxEvent
├── repository/             OutboxEventRepository
└── publisher/              OutboxPollingPublisher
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

Last verified 2026-10-11 on macOS (Apple silicon), Docker 29.7.2, JDK 21:

- `./gradlew test`: **77 tests, 0 failures, 0 skipped**, run uncached. That includes every
  Testcontainers test against real Redis, Postgres and Kafka. Of the 77, 66 are the state-machine
  unit test (all 64 `(from, to)` pairs plus 2) and 11 are integration tests.
- Full local stack booted from `docker-compose.yml` (Redis, Postgres, Kafka in KRaft mode,
  Prometheus) with all five services running.
- Two control-plane instances: exactly one holds the global leader lock; after `kill -9` of the
  leader the follower took over in 23.4s (the remaining lease), and the deployment API kept
  working on the survivor with strictly increasing fencing tokens.
- Gateway: the live split follows the published weight (0/25/50/100% measured over 200 requests
  each), a weight change reaches the gateway in about 7ms (p50; 10.7ms max over 30 flips), and a
  k6 run of 6,001 requests across six weight flips had zero failures (`loadtest/weight-flip.js`).

Not yet exercised against real data: the control plane reading real canary metrics from
Prometheus, and a full rollback ending in a Kafka event.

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
