# StateCraft: project context for continuing in a new chat

Snapshot taken 2026-10-13. Paste this whole file at the start of a new chat, then say what you want to
build next. Everything below was verified against the repo and real runs on that date; where something is
a recommendation or an unverified belief it says so.

## 1. What this project is

StateCraft is a canary-release control plane, built as a backend distributed-systems project (the roadmap
doc is titled "CanaryGuard / Statecraft — Build Roadmap"). A weighted gateway splits traffic between a
**stable** and a **canary** version of a service; a control plane ramps the canary's weight while its
Prometheus metrics look healthy and rolls it back if they do not; a per-deployment state machine with
fenced locks tracks each rollout; rollbacks are made durable with a transactional outbox published to Kafka.

## 2. Where everything lives

| Thing | Location |
| --- | --- |
| Repo (local) | `/Users/prerna/IdeaProjects/state-craft` (IntelliJ project; Gradle multi-module, Kotlin DSL) |
| Remote | https://github.com/prernak456/state-craft.git, branch `feature/phase_1_updates` |
| Pushed commits | `5e2a6f6` Initial Commit - Phase 1, `6dafac5` Directory Changes, `b7e92b0` local-run bug fixes + Phase 2 baseline tooling |
| **Not yet committed** | All Phase 2 code and the fixes listed in section 8 (about 30 changed/new files). `git status` shows them. Nothing was committed or pushed since `b7e92b0` because the user did not ask. |
| Roadmap doc (Claude Docs) | doc id `1eb61307-819b-4d25-9c3c-6e296be3a2d0`, https://claude.ai/artifact/4nxUeU6EVcGXu24TPaMdfu . Tabs: main roadmap (tab `d0e83a10-596f`, body `546601d2-b5bf`), Decision Records (`010927bb-b4bb`, body `f4ca7c71-5093`), Notes & Q&A (`03faa5bf-a7c9`, body `7c4eef1f-d1b1`), Phase 1 — Implementation Architecture (`995e8345-88ff`, body `a9cf6739-ae1b`), Phase 2 — Traffic Router (`26e57250-59ef`, body `2ef1ff5a-4ca7`). A second, older, static-HTML artifact with the same title (`1nAVTjzQFjnB8aekcHVbzY`) is NOT the live roadmap. |
| Novice explainer of Phase 2 (separate doc) | https://claude.ai/code/artifact/2ff9d780-7d8c-4f04-93a3-94b5c7749ba3 |
| README | `README.md` in the repo: architecture, package layout, how to run, verification status, known simplifications |

The user's own checklists in the roadmap's main tab (Phases 1 to 5) are unticked. They are the user's content: do not edit or tick them unless asked.

## 3. Stack and environment

- Java 21, Spring Boot 3.3.5, Spring Cloud 2023.0.3 (Gateway), Gradle 8.10.2 wrapper with a version catalog (`gradle/libs.versions.toml`), Redisson 3.34.1, Testcontainers 1.21.4, Flyway (Boot-managed), Postgres 16, Redis 7, Kafka (compose uses `apache/kafka:3.8.0` in KRaft mode; the outbox-relay test uses `confluentinc/cp-kafka:7.6.1`), Prometheus v2.55.1, k6 v2.3.0.
- Machine: macOS, Apple silicon. System `java` is JDK 25, which Gradle 8.10.2 cannot run on, so `gradle.properties` pins `org.gradle.java.home` to the Homebrew JDK 21 (`/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home`). That path is machine-specific. Homebrew also has `gradle`, `openjdk@21`, `k6`.
- **Docker Desktop must be running** (compose and every Testcontainers test). Docker 29 rejects API versions below 1.40, which Testcontainers 1.20.x sends, hence 1.21.4.
- `org.gradle.caching=true`: a plain `./gradlew test` may restore results FROM-CACHE instead of running them. For a real run use `./gradlew cleanTest test --no-build-cache`.
- macOS BSD tools: `sed` has no `\|`, `date` has no `%N`; `sleep N` chained before other commands can be blocked by the tooling.

## 4. Architecture

Services (all Spring Boot, jars run on the host; only infrastructure runs in Docker):

| Module | Port | Role |
| --- | --- | --- |
| `gateway-service` | 8080 | Spring Cloud Gateway (WebFlux). `WeightedRouting` filter splits `/workload/**` between stable and canary. |
| `control-plane-service` | 8082 | Blocking Spring MVC + JPA. Canary decision loop, rollback saga, outbox writer, deployment state machine REST API. |
| `workload-service` | 8090 stable, 8091 canary (`--spring.profiles.active=canary`) | The thing being deployed: item CRUD over Postgres, `/version`, tags its metrics with `workload_version`. Expand/contract Flyway migrations. |
| `outbox-relay-service` | 8083 | Polls `outbox_event`, publishes to Kafka, marks `published_at`. Has no Flyway; must start after control-plane (which owns the table). |
| `common-lib` | none | Shared records/constants: `CanaryWeightUpdate`, `DeploymentRollbackEvent`, `RedisChannels`, `KafkaTopics`, `CanaryWeightScripts`, and the Lua script `redis/publish-canary-weight.lua`. |

Infrastructure (`docker-compose.yml`): Redis 6379, Postgres 5432, Kafka 9092, Prometheus 9090 (scrapes every service at `host.docker.internal:<port>/actuator/prometheus`).

Databases: `statecraft` (control-plane: `weight_history`, `outbox_event`, `deployment`, `deployment_transition`; outbox-relay reads/updates `outbox_event` here) and `statecraft_workload` (workload-service only; created by `docker/postgres/init/01-create-workload-db.sql`, which runs only on a fresh Postgres data dir). They are separate because both services run Flyway V1, V2... and collided on one `flyway_schema_history`.

Redis: channel `statecraft:canary-weight-updates`; keys `statecraft:canary-weight:current` (latest update JSON) and `statecraft:canary-weight:version` (counter); global leader lock `statecraft:control-plane-leader-lock`; per-deployment fenced locks `statecraft:leader:lock:{deploymentId}`. **Redis is not persisted.** Kafka topic: `statecraft.deployment.rollback-events` (key = eventId).

Package layout (each service keeps its `*Application` class at the root package):
- `control-plane-service` (`com.statecraft.controlplane`): `config/`; `deployment/{api,service,statemachine,lock,domain,repository,exception}`; `canary/` with `WeightDecisionEngine` plus `leader/`, `metrics/` (`PrometheusClient`, `PromQueries`, `MetricSample`, `PrometheusQueryResponse`), `saga/`, `outbox/`, `weight/` (`WeightPublisher`, `WeightHistory`).
- `gateway-service` (`com.statecraft.gateway`): `routing/` (`WeightedRoutingGatewayFilterFactory`, `RoutingWeight`, `RoutingWeightHolder`, `RoutingDecider`, `StickyBucket`, `RoutingTarget`, `RoutingConfig`), `messaging/WeightSynchronizer`.
- `workload-service`: `item/{api,domain,repository}`. `outbox-relay-service`: `domain/`, `repository/`, `publisher/`.

## 5. How the main mechanisms work

**Deployment state machine (Phase 1).** States: INIT, EXPANDING, CANARY_ROUTING, PROMOTING, CONTRACTING, COMPLETE, ROLLING_BACK, plus ROLLED_BACK added as ROLLING_BACK's terminal state. `DeploymentStateMachine` is a pure transition table; abort is allowed from any non-terminal state. REST: `POST /deployments`, `GET /deployments/{id}`, `POST /deployments/{id}/abort`. Every transition: acquire a short-lived per-deployment `RFencedLock` (5s wait, 10s lease, no watchdog), read state, validate the edge, run `UPDATE ... WHERE last_fencing_token < :token` (0 rows means stale, `StaleFencingTokenException`), insert a history row, all in one DB transaction. A Postgres partial unique index (`service_id` where state not COMPLETE/ROLLED_BACK) allows one active deployment per service. Exceptions map to 404, 409 (conflict, illegal transition, stale token) and 503 (lock unavailable).

**Weight protocol (Phase 2).** The control plane publishes through one Lua script that atomically INCRs the version counter, SETs the update as the current weight, and PUBLISHes it. `CanaryWeightUpdate` carries `version`; gateways order by version, never by timestamp (a control-plane clock skew cannot make updates look old). A message with no version deserializes as 0 and is never accepted.

**Gateway (Phase 2).** `RoutingWeightHolder` holds an immutable `RoutingWeight` in an `AtomicReference`; `offer` is a compare-and-set loop that installs a candidate only if its version is strictly newer. `WeightSynchronizer` subscribes to Pub/Sub, reads the current-weight key at startup, and re-reads it every 10s (`statecraft.weight.resync-interval-ms`), so a restarted gateway or a missed message recovers. The filter (order 10001, just after `RouteToRequestUrlFilter`) overwrites host and port of the resolved URL. A request goes to the canary when its bucket (0-99) is below the weight. The bucket is `StickyBucket.of(identity)` (FNV-1a plus a SplitMix64 finalizer, fixed across instances and restarts) where identity is the `X-User-Id` header, else the `statecraft_sticky` cookie, and a request with neither gets a fresh session cookie; with sticky settings blank it is a random draw. Raising the weight only moves users stable to canary. Response header `X-Statecraft-Routed-To`. Metrics: `statecraft_gateway_routed_total{target}`, `..._canary_weight_percent`, `..._canary_weight_version`, `..._weight_updates_total{result=applied|stale}`.

**Canary decision loop (`WeightDecisionEngine`, every 10s, leader-gated by the GLOBAL `LeaderElectionService`).** Config under `statecraft.canary.*`: target 50, step 10, P99 limit 500ms, error-rate limit 0.05. It fails closed: Prometheus unavailable means hold; no data while weight > 0 means hold; no data at weight 0 means take the first step; P99 or 5xx breach means `RollbackSagaOrchestrator.rollback` then weight 0 and halted until `resume()` (which has no caller). It keeps checking after reaching the target. On becoming leader it adopts the published weight, and stays halted if the last published reason started with "rollback". The saga writes `weight_history` plus `outbox_event` in one transaction (`OutboxWriter`), then publishes weight 0. `PromQueries` exclude `/actuator.*` URIs (Prometheus scrapes would otherwise count as canary traffic) and the error-rate numerator uses `or vector(0)`.

## 6. Roadmap status

| Phase | Status |
| --- | --- |
| 1 Control Plane Core | Built and tested. Not wired to the canary loop (see section 9). |
| 2 Traffic Router | Built and tested; definition of done demonstrated (section 7). Code uncommitted. |
| 3 Telemetry Evaluator and Auto-Rollback | **Not started as specified**, although a simple fail-closed loop exists. Roadmap items: scheduled Prometheus poller (sliding window), lock-free redundant-safe polling with only the write needing lock plus fencing token, per-deployment SLO thresholds, minimum sample-size guard, on breach transition to ROLLING_BACK + weight 0 + saga event, promote path 5/25/50/100 after N clean windows, integration test injecting synthetic 5xx and confirming rollback within one evaluation window. |
| 4 Schema Engine | Not started. Flyway `expand/` and `contract/` locations exist only in workload-service as a tooling demo (profile `expand-only`). Roadmap: control plane runs expand before canary traffic, contract only after COMPLETE, destructive-DDL guardrail, worked column-rename example, full-sequence Testcontainers test. |
| 5 Saga Messaging | Partly pre-built (outbox table, polling relay, Kafka topic). Roadmap wants `DEPLOYMENT_ROLLED_BACK` / `DEPLOYMENT_PROMOTED` event schemas, an idempotent consumer stub, and a crash test (kill between DB commit and Kafka publish). Current event is `DeploymentRollbackEvent`. |
| Stretch | Kayenta-style statistical analysis, multi-region, web UI, chaos harness, Helm/K8s. |

## 7. Running and verifying

```bash
scripts/stack.sh up            # infra + 2 workload instances + gateway   (Phase 2 demo)
scripts/stack.sh up full       # also control-plane + outbox-relay
scripts/stack.sh status|logs <service>|down   # logs/pids in .stack/
scripts/publish-weight.sh 25   # stand-in for the control plane (runs the same Lua script)
scripts/check-split.sh 200     # tally which backend answered
scripts/run-loadtests.sh       # Phase 2 DoD: zero-drop flips (k6), sticky (k6), propagation latency (python)
CONTROL_PLANE_ARGS="--statecraft.canary.p99-threshold-ms=0.001" scripts/stack.sh up full   # force a rollback under load
./gradlew cleanTest test --no-build-cache
```

Do not use `publish-weight.sh` while control-plane is running: its loop publishes weights itself.

Verified on 2026-10-13: **160 tests, 0 failures, 0 skipped**, uncached (control-plane 108, gateway 47, outbox-relay 1, workload 4); all 5 Prometheus targets UP; k6 flip test 6,000 requests / 12 flips / 0 failed / p95 1.5ms; sticky test 7,400 requests / 0 violations; publish-to-routed latency p50 5.2ms, worst 7.1ms; restarted gateway recovered weight 60 (version 117) from Redis; a forced rollback traced gateway to 0%, `weight_history` + `outbox_event` rows, relay `published_at` set, event on the Kafka topic, loop stayed halted, including after a control-plane restart; `kill -9` of the global leader gave takeover in 23.4s (remaining watchdog lease); SIGTERM of control-plane now exits in 1s. A mutation check (breaking the filter, decider and holder) failed 9 gateway tests.

## 8. Bugs found and fixed (do not reintroduce)

1. `PrometheusClient` never sent a query: PromQL braces were read as URI template variables. Fixed by passing the query as a URI variable; tested against a real HTTP server.
2. No `http_server_requests_seconds_bucket` series (Spring default): enabled `management.metrics.distribution.percentiles-histogram.http.server.requests` in workload-service.
3. Prometheus's own scrapes counted as canary traffic: PromQL excludes them with `uri!~"/actuator.*"` on every selector.
4. Error-rate query empty when there are no 5xx: `or vector(0)` on the numerator.
5. The loop failed open, re-ramped after a rollback, forgot state on restart/failover, and stopped watching at the target: all fixed (section 5).
6. SIGTERM hung 100+ seconds in Reactor Netty's shutdown hook while the leader kept renewing its lease: replaced `WebClient` with `RestClient` (JDK HTTP client), removed WebFlux from control-plane.
7. Prometheus's `+Inf` is not parseable by `Double.parseDouble`: handled explicitly (treated as no data).
8. Flyway collision between workload-service and control-plane on one database: separate database.
9. outbox-relay had no web server, so port 8083, `/actuator/health` and its scrape target did not exist: added `spring-boot-starter-web`.
10. Testcontainers 1.20.x vs Docker 29: upgraded to 1.21.4.
11. Test-only traps: `@SpringBootTest` disables metric exporters, so use `@AutoConfigureObservability` to reach `/actuator/prometheus`; k6 clears the cookie jar every iteration unless `noCookiesReset: true`; `MockServerHttpRequest.get(String)` treats the string as a URI template and re-encodes `%`.

## 9. Open issues, most important first

1. **The state machine and the canary loop are not connected.** A deployment entering CANARY_ROUTING starts no ramp; a breach does not move a deployment to ROLLING_BACK. `RollbackSagaOrchestrator` hardcodes the deployment id `"workload-service"`. The weight is a single global value (one canary), not per deployment or per route.
2. **Design conflict.** The user's Notes/Decision Records conclude that per-transition locking is the default, polling should be lock-free and redundant-safe (any instance polls; only the write takes the lock plus fencing token). The code still gates the loop behind the global `LeaderElectionService` (`RedissonRedLock`, deprecated upstream, single node). Phase 3 should reconcile this, probably by retiring the global leader election.
3. Nothing advances a deployment past EXPANDING (only start and abort have endpoints); a forgotten deployment blocks its service forever via the unique index. No timeout.
4. No way to resume after a rollback (`resume()` has no caller); the only route is publishing a non-rollback weight by hand and restarting control-plane.
5. The ramp is naive: fixed step, fixed global thresholds, no minimum sample size, no comparison against stable, no consecutive-breach rule (Phase 3 and stretch items).
6. Redis not persisted: if it loses data, versions restart at 1 while gateways hold higher ones and ignore new updates (watch `weight_updates_total{result="stale"}`); restart gateways or enable persistence. A gateway cannot start while Redis is down.
7. `X-User-Id` is client-supplied, so stickiness is a hint, not a security boundary.
8. workload-service has no fault injection (no way to produce 5xx or latency on demand), which Phase 3's synthetic-5xx integration test needs. Its `/version` endpoint lives in `ItemController` (a smell).
9. Two simultaneous writers at the same instant is reasoned about (Postgres row locking plus the conditional UPDATE) but no test forces it.
10. Postgres outage mid-request returns a plain 500; no retry or circuit breaker. Prometheus targets are hard-coded `host.docker.internal`.
11. `gradle.properties` JDK path is machine-specific.
12. The full-stack runs (Prometheus, rollback, restart) were manual and are not in the automated suite.
13. Phase 2 work is uncommitted.

## 10. Suggested starting point for Phase 3 (a recommendation, not a decision)

1. Decide the weight's scope first: today it is one global weight. If more than one service/deployment needs canarying, the Redis channel/key, `RoutingWeightHolder` and the route need a deployment or route id.
2. Add a per-deployment evaluator that every control-plane instance runs without a lock: for each deployment in CANARY_ROUTING, query Prometheus (reuse `PrometheusClient`/`MetricSample`/`PromQueries`), apply a minimum sample size and a consecutive-breach rule, and only on a decision acquire `DeploymentLeaderElector` and call a fenced transition (`CANARY_ROUTING` to `PROMOTING` or `ROLLING_BACK`) with the outbox write and weight publish in the same step.
3. Move SLO thresholds onto the deployment (new Flyway V3).
4. Add failure injection to workload-service, then the Phase 3 integration test (synthetic 5xx leads to rollback within one window).
5. Retire `LeaderElectionService` once 2 is in.

## 11. Working notes about this user and this setup

- Works in IntelliJ and the Claude Code desktop app; uses a Claude Docs roadmap with tabs and expects updates to it, but treats the checklists as their own.
- Commit or push only when asked explicitly.
- Wants real verification and honesty about what was and was not run (it has repeatedly paid off: most bugs above were found only by running against real infrastructure).
- Likes explanations with diagrams and concrete examples, including novice-level write-ups.
- When something fails, check whether the code or the test is wrong before changing code (the sticky k6 failure was the test).
- Verified Redisson facts (from the jar, not memory): `RedissonClient.getFencedLock`, `RFencedLock.tryLockAndGetToken(wait, lease, unit)` (no checked exception), `Config.setCheckLockSyncedSlaves(boolean)` (on `Config`, not `SingleServerConfig`), `RedissonAutoConfigurationCustomizer`. Redisson locks are reentrant per (client, thread), so lock-contention tests must use a second thread.
