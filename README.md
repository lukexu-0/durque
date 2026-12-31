# durque

Run durable Java workflows on PostgreSQL, inside the same Spring Boot process that writes your business data. Add more JVMs to share execution. The REST server is a runnable example, not a required coordinator.

**Java 27 · Spring Boot 4.2 · PostgreSQL 18+**. No preview flags. The SDK uses JDBC; Flyway manages its own `durque` schema.

## Try the order workflow

With Docker Compose v2, Python 3, `curl` and `jq`:

```sh
scripts/init-local
compose() { docker compose --env-file .durque/local/.env "$@"; }
compose up --build --wait
store() {
  { printf 'Authorization: Bearer '; cat .durque/local/store.token; } |
    curl -q -fsS --noproxy '*' -H @- "$@"
}
base=http://127.0.0.1:8080/api/v1
id=$(store "$base/runs" -H 'Content-Type: application/json' \
  -d '{"tenant":"store","workflow":"order","version":1,"key":"sale-42","input":"parcel"}' | jq -er .id)
store "$base/runs/$id" | jq
store "$base/runs/$id/history?limit=20" | jq
```

The API and a second worker share one database. `reserve` and `route` can run together. Approval unlocks either `ship` or `pickup`; `confirm` waits for the join and a 150 ms durable delay. Resubmit the same request to get the original ID. Use a **new key** with input `pickup` for collection or `decline` to exercise the release compensation. To inspect the application effect independently:

```sh
compose exec -T postgres sh -c 'PGPASSWORD="$DURQUE_DB_PASSWORD" exec psql -Xw -U durque -d durque' <<'SQL'
SELECT run_id, order_id, state FROM order_demo.reservations;
SQL
```

`compose down` retains the database volume. Keep `.durque/local/` private and backed up separately from source control. Rerunning the initializer reuses the same files; it refuses to replace an incomplete set. The initialization SQL runs only on a **new** PostgreSQL volume. When upgrading an existing installation, provision the new grants separately and rotate existing login passwords deliberately rather than pointing new credentials at an old volume.

Keep `deploy/init.sql` readable by the container's PostgreSQL user. If a backup moves to another path, review the absolute `DURQUE_SECRETS_DIR` and `DURQUE_MONITOR_UID` bindings before reuse; initialization rejects stale bindings.

## Standalone access control

The server requires `DURQUE_ACCESS_FILE` at startup. Each line is the lowercase SHA-256 digest of a high-entropy bearer value, one space, then its grant. Generate bearer values with **32 random bytes encoded as 64 lowercase hex characters**. Hash the ASCII hex string without the file's trailing newline. Never use a password as a token. The application containers mount the digest list, not the tenant bearer files.

| Grant | Authorized operations | Local credential |
| --- | --- | --- |
| `TENANT store` | Submit, read, inspect history and fork only the exact `store` tenant | `store.token` |
| `TENANT benchmark` | Same operations on the separate `benchmark` tenant | `benchmark.token` |
| `ADMIN` | Change scheduling, pause/resume tenants and configure buckets; no run access | `admin.token` |
| `MONITOR` | Read `/actuator/prometheus` only | `monitor.token` |

Use the `Authorization: Bearer` header only. Grant tenant identifiers are case-sensitive, nonblank and contain no whitespace. For rotation, provision the old and new digests as distinct lines with the same grant. Restart every API and worker JVM with the new file, switch clients, then remove the old digest and restart again. Lost credentials remain valid on replicas that have not reloaded. Only `/actuator/health` is public and reports status without details.

Keep the Compose ports on loopback. For remote applications terminate TLS **before** accepting a token, restrict the management network and enforce rate limits. Do not attach credentials to URLs, logs, workflow payloads or trace attributes. The SDK is a trusted in-process interface, not an authorization boundary.

## Embed in an application

Set `JAVA_HOME` to a JDK 27 installation, then install the libraries locally with `./mvnw -pl durque-spring-boot-starter -am install`. Add `io.durque:durque-spring-boot-starter:0.1.0-SNAPSHOT` and configure a PostgreSQL `DataSource`. The database role needs permission to create and migrate the `durque` schema. Define one `Workflow` bean per version:

```java
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Workflow;
import java.time.Duration;
import org.springframework.context.annotation.Bean;

@Bean
Workflow dispatch() {
    return Workflow.builder("dispatch", 1)
            .revision("address-rules-1")
            .step(Step.named("route", ctx -> StepResult.routed(
                    ctx.input().startsWith("local-") ? "local" : "carrier", ctx.input())))
            .step(Step.named("collect", ctx -> StepResult.complete("COLLECT"))
                    .when("route", "local"))
            .step(Step.named("ship", ctx -> StepResult.complete("SHIP"))
                    .when("route", "carrier").retry(4, Duration.ofMillis(200)))
            .step(Step.named("record", ctx -> {
                String method = ctx.outputs().getOrDefault("ship", ctx.outputs().get("collect"));
                return StepResult.complete(method).withEffect(connection -> {
                    try (var update = connection.prepareStatement(
                            "UPDATE orders SET method = ? WHERE id = ?")) {
                        update.setString(1, method);
                        update.setString(2, ctx.input());
                        if (update.executeUpdate() != 1) {
                            throw new java.sql.SQLException("Order not found");
                        }
                    }
                });
            }).after("collect", "ship"))
            .build();
}
```

Assuming an application table `orders(id text primary key, method text)`, inject `io.durque.spring.DurqueClient` into a Spring service. Call `client.submit(new Submission("store", "dispatch", 1, orderId, orderId))` in the JDBC `@Transactional` method that writes the order. They commit or roll back together. A connection bound only for cleanup does not count as enlistment. An unrelated JDBC transaction is rejected; without a transaction the client opens one.

Submit **before** commit. With Spring synchronization enabled, local worker wakeups are coalesced per transaction and issued only after commit. Rollbacks and rolled-back savepoints do not publish work. Simultaneous active transactions on multiple JDBC managers are ambiguous and rejected. Spring's raw `TransactionSynchronization.afterCommit()` can still expose a bound connection with no commit left. Start a fresh transaction for work triggered after commit, or use a transactional outbox.

Without Spring, depend on `io.durque:durque-postgres` and supply a connection pool:

```java
var engine = new io.durque.postgres.Durque(dataSource, java.util.List.of(dispatch()));
try (var worker = engine.start(io.durque.WorkerConfig.defaults("node-a"))) {
    var id = engine.submit(new io.durque.Submission("store", "dispatch", 1, "sale-42", "42"));
    // Keep the worker alive for the lifetime of the application.
    var run = engine.find(id).orElseThrow();
}
```

Use `engine.submit(connection, request)` to join a caller-managed JDBC transaction with autocommit off. Commit or roll it back yourself. Use PostgreSQL `READ COMMITTED` for fresh conflict lookups. At stricter isolation levels be prepared to retry the entire business transaction on serialization failure. The engine never retries a transaction whose commit outcome is unknown. Close workers before closing the pool. For custom runtimes the low-level API separates `claim`, `heartbeat`, `invoke`, `complete`, `fail` and `reconcile`.

For a caller-managed transaction, call `engine.signal()` **after** a successful commit to wake idle local workers instead of waiting for a poll. A signal is only a hint: PostgreSQL still determines eligibility and ownership.

## Execution contract

- **Delivery is at least once.** Actions run outside the transaction and can overlap after a partition, lease loss or explicit speculation. Put application SQL in `withEffect`, never in the speculative computation. Durque locks the run, validates the current worker, fence and database deadline, and commits the winning effect, output, successor decisions and history in one transaction. A losing completion returns `false` without calling its effect. Effects must not commit, roll back or close the supplied connection. Keep them short.
- **Effects are trusted callbacks.** Standard JDBC connection, statement, metadata and result handles are scoped to the callback thread and lifetime. Attempts to close the connection or control its transaction fail the effect even if the callback catches the exception. This guard is not a sandbox: it does not parse SQL or wrap vendor-specific values. Never issue transaction commands as SQL.
- **External services are not part of PostgreSQL.** Pass `ctx.idempotencyKey()` to an idempotent endpoint or write an outbox entry in the effect. The key is stable across attempts and distinct for compensation. A remote service that ignores the key can see duplicates. A lost database acknowledgement is not proof of rollback.
- **Submission** is keyed by `(tenant, key)`. Changing the payload, workflow, pinned version or fork origin conflicts. Version `0` resolves to the highest version registered on the submitting JVM on first use only. An existing key keeps its original version.
- **Recovery** uses heartbeats and database time. Expired attempts are reconciled during claims or explicitly with `reconcile(limit)`. `ctx.save("page-42", write)` atomically commits an intermediate effect and a unique progress token. On retry, read `ctx.checkpoint()` and resume. Repeating an old token neither reapplies its write nor rewinds progress. A distinct token represents new work. Intermediate writes are disallowed for speculative forward steps.
- **Graph rules:** every incoming edge must settle. `.when(parent, route)` adds an edge and requires that exact successful route; multiple conditions are ANDed. Unconditional joins ignore skipped branches when another predecessor succeeded. An entirely skipped subtree stays skipped. `ctx.outputs()` contains successful direct dependencies, plus the step's original result during compensation.
- **Failures:** `.retry(n, initialBackoff)` counts the original attempt and uses capped exponential backoff. Exhaustion cancels unfinished work and revokes its leases. Completed steps with `.compensate(action)` unwind in reverse topological order, one at a time. Compensation has its own retry budget. `COMPENSATION_FAILED` requires intervention. Intermediate checkpoint effects of an unfinished step are already committed and need their own business recovery policy.
- **Deployments:** persisted runs are pinned to workflow name, version and a graph fingerprint. The digest includes revision and declared options, not Java bytecode. Bump the version for changed handlers and use `.revision(...)` to identify handler semantics. Deploy workers serving both versions before switching producers. Retire old code only after old runs and compensations drain. Workers skip unknown fingerprints; a mismatched definition cannot publish new runs under an existing version.

### Local sequential stages

Use `LocalChain` for short sequential operations that share one worker slot and retry policy. Each intermediate output is checkpointed before the next stage runs. A retry or replacement worker resumes with the last committed output. The final output is the step result.

```java
var process = io.durque.LocalChain.of(java.util.List.of(
        text -> text.strip(),
        text -> text.toLowerCase(java.util.Locale.ROOT),
        text -> text.replace(' ', '-')));
var workflow = Workflow.builder("slug", 1).revision("normalize-v1")
        .step(Step.named("normalize", process)).build();
```

Use this on a non-speculative root step. A stage may run again if its result didn't commit. Change the workflow version and revision when changing the stage sequence or logic. Use separate DAG nodes instead when stages need their own tenant turns, pause boundaries, rate limits, deadlines, compensations or dispatch to another JVM.

## Scheduling

The Spring starter starts a worker when a `DataSource` and workflows are present. Set `durque.worker.enabled=false` for a submission-only process. Worker properties under `durque.worker` include `id`, `min-concurrency` (2), `max-concurrency` (32), `lease` (30s), `poll-interval` (200ms) and `target-latency` (500ms). Pool shutdown drains admitted actions; set timeouts on external calls. Allow connection headroom for heartbeats and foreground application work.

`worker.close()` can be requested from an action or observer, but that callback cannot wait for itself. An external closer waits for the handlers and pending renewals to drain. `worker.isTerminated()` distinguishes a completed shutdown from a close request.

```java
engine.configureTenant("store", new io.durque.TenantPolicy(3, 12));
engine.configureBucket("carrier", new io.durque.BucketPolicy(20, 5.0));
```

Tenant rows store weighted deficit and rotation position. Each rotation earns the tenant's weight; `.cost(n)` consumes deficit. A contended dispatcher turn is not a free pass for a lower-weight tenant. Busy run rows and renewing tenants can be bypassed. Quotas count live physical attempts across JVMs; reducing a quota does not revoke existing work. `.bucket("carrier")` consumes one global token per attempt, including a hedge. An unconfigured bucket blocks its steps. The example admits a burst of 20, then replenishes five per second.

`engine.pauseTenant("store", true)` durably stops new admissions for an existing tenant, including hedges and compensations. Running attempts may renew, finish and release their slots. Recovery still reaps expired attempts. Use `false` to resume. No other tenant is paused and no credit or tokens are minted. This is a drain control, not cancellation.

Each JVM uses virtual threads, a bounded adaptive limit driven by errors and latency, and `worker.healthy(false)` to constrain new admissions. `.delay(duration)` and retry deadlines persist in PostgreSQL. The local hierarchical timing wheel drives wakeups and renewals. A successful standalone submission or fork signals idle workers on the same engine **after commit**. Polling discovers caller-owned commits and submissions from other JVMs. Database time decides eligibility; lease budgets use whole milliseconds. `.speculateAfter(duration)` allows one redundant attempt per logical round. Only use it for repeatable work.

## Inspect, replay and fork

`engine.history(id)` lists ordered revisions starting at 1. `engine.at(id, revision)` reconstructs an immutable view from the run header and step deltas. `engine.fork(id, revision, newKey)` creates a separate execution at a running or successful revision. It retains completed outputs and saved progress, resets outstanding attempts and does not inherit compensation rights over the parent's work. A completed fork does not replay effects. Fork before failure, not during compensation.

**A fork is not a database restore or a sandbox.** It neither copies nor undoes business rows. Remaining actions run against the configured services with new idempotency keys. Treat history, error messages and checkpoint tokens as sensitive; plan retention and backups for the application and `durque` schemas together.

Prefer `var runs = engine.tenant(authenticatedTenant)` when serving callers. `runs.find(id)`, `runs.at(id, revision)`, `runs.history(id, after, limit)` and `runs.fork(id, revision, newKey)` constrain access in SQL. The history cursor is exclusive: pass `0` initially, then `HistoryPage.nextAfter()` until it is `null`. A later poll can use the last consumed revision to see subsequent commits.

| HTTP endpoint | Contract |
| --- | --- |
| `POST /api/v1/runs` | `{tenant, workflow, version, key, input}` → `202 {id}`; `input` is text |
| `GET /api/v1/runs/{id}` | Current run and steps, with a revision `ETag` |
| `GET /api/v1/runs/{id}/history?after=0&limit=100` | Ordered array; follow `Link: <…>; rel="next"` when present, up to 500 entries per page |
| `GET /api/v1/runs/{id}/revisions/{revision}` | Historical view with a revision `ETag` |
| `POST /api/v1/runs/{id}/forks` | `{revision, key}` → `202 {id}` |
| `PUT /api/v1/tenants/{name}` | `{weight, maxInFlight}` → `204` |
| `PUT /api/v1/tenants/{name}/admission` | `{"paused": true}` or `{"paused": false}` → `204` |
| `PUT /api/v1/buckets/{name}` | `{capacity, tokensPerSecond}` → `204` |

Cache validators (`If-None-Match`) are checked **after** tenant authorization. Matching validators return `304`; an inaccessible UUID and a missing UUID both return `404`. HTTP responses omit internal errors, checkpoints, worker identifiers and event detail. Inputs and outputs remain visible to the owning tenant.

Missing/invalid credentials return `401`, the wrong role or a mismatched submission tenant `403`, invalid JSON/options `400`, conflicting keys `409` and store failures `503`. Do not send bodies with `GET`. Uncompressed JSON request bodies are limited to 1 MiB, even when chunked (`413`); unsupported content encodings return `415`. Strings are limited to 256 KiB of characters and nesting to 16 levels. For an uncertain submission, retry with the same key and payload.

## Verification and debugging

Run from the repository root. Set `JAVA_HOME` to JDK 27. The checked-in wrapper pins Maven and the distribution checksum. The packaged E2E harness needs Python 3 and PostgreSQL 18+ server tools (`pg_config`, `psql`, `initdb`, `pg_ctl`, `postgres`) on the path. Run it on a POSIX system as a non-root user. It uses loopback, disposable credentials and separate databases.

```sh
scripts/lint                         # ShellCheck, actionlint, Python syntax, Compose
./mvnw spotless:apply               # format Java after changes
scripts/verify                       # Testcontainers integration + native packaged E2E
scripts/with-postgres scripts/verify # alternative: no Docker daemon needed
scripts/smoke-compose                # verified JAR, Compose ≥2.24.4, curl --json, jq
scripts/prove                        # Lean 4 + TLA+/TLC, independent of Maven
```

To verify the packaged library inventory locally, run `./mvnw -B -pl durque-server -am -Prelease -DskipTests clean package` and `scripts/verify-sbom` with the default local Maven repository. The check verifies every nested JAR by digest. Dependency-only Spring Boot starters stay in the SBOM but not in the runtime JAR; the verifier checks their digests, manifest markers and absence of classes.

`verify` enforces compiler warnings, formatting and Checkstyle. It starts a producer-only JVM and a worker-only JVM concurrently on an empty database, checks authorization, admission, pagination, cache validators and business effects, then restarts a combined JVM to replay and fork. `smoke-compose` exercises the packaged JAR with restricted database roles, separate credentials and authenticated Prometheus scrapes on random loopback ports. The `release` Maven profile produces a per-module CycloneDX `target/bom.json`. CI compares the rebuilt JAR with the tested artifact and checks the runtime inventory against the bundled libraries before publishing artifacts on `main`.

`ChaosIT` kills a worker process, terminates database sessions, cuts TCP connections and races duplicate deliveries. `FencingSchedulesIT` explores 72 feasible orderings of two deliveries, expiry, failure, completion and replay on PostgreSQL. Additional generated tests vary fork cuts, conflicts, compensation outcomes, quotas, retry budgets, clock boundaries and Spring enlistment.

To reproduce a schedule without threads, add `durque-testkit` to your test dependencies:

```java
var simulation = new io.durque.testing.Simulation(42, 2)
        .lease(Duration.ofSeconds(3))
        .latency(attempt -> Duration.ofSeconds(1))
        .partition(0, Duration.ofMillis(500), Duration.ofSeconds(4))
        .duplicateAfter(Duration.ofMillis(100))
        .start(pureWorkflow, "order-123");
var status = simulation.run();
var trace = simulation.history();
```

Replay requires the same seed, fault configuration and deterministic handlers. Use `simulation.clock()` for time and `advance(duration)` for stepping. The simulator runs the graph planner and models competing deliveries, leases, retries and outages. It rejects SQL effects; it does not model JDBC transactions, quotas or token buckets. Use the PostgreSQL suite for those.

### What is proved

`scripts/prove` checks the [Lean theorems and TLA+ models](verification/) on JDK 27. On Linux x86-64 and macOS arm64 it downloads checksum-pinned TLC 1.8.0 and Lean 4.37.1 under `.durque/` (about 690 MB compressed; `curl`, `shasum`, `tar` and `zstd` required). Set `LEAN` to an installed executable to skip the Lean download. TLC also runs six deliberately broken configurations. Each must violate its **specific** invariant; traces are kept in `.durque/counterexamples/`.

| Invariant | Formal evidence | Executable boundary |
| --- | --- | --- |
| A worker write needs matching identity and an unexpired lease **after** locking. Reaping cannot revive a fence. One winner, at most one write per checkpoint token and phase. | `Fencing.lean` induction over arbitrary finite traces; `Fencing.tla` checks two rounds, four fences, six ticks, two tokens. Removing the post-lock check admits an expired write. | `PostLockIT`, `FencingSchedulesIT`, `AtomicityIT` |
| A delayed renewal cannot silently consume a newly allocated slot. A successful claim fits the current cap. | `Admission.lean` slot ledger; `Admission.tla` checks four tasks, caps 1–2 and three clock values. Removing the renewal lock **or** reusing a stale snapshot overbooks a tenant. | `AdmissionRaceIT` with real lock waits and different pool isolation defaults |
| Jumping empty rounds preserves the first affordable head and exact debit. Positive weights and costs ≤100 bound an eligible head's wait to 100 **visits**, not 100 polls. | `Admission.lean`; `Rotation.tla` checks two dispatchers, two backlogged queues, weights 1–4 versus 1 and two rotations. Skipping a locked turn violates the weighted prefix. | `DispatchIT`, `AdmissionRaceIT` |
| Token conservation, earliest affordable microsecond and one refill calculation per bucket; advancing the wheel misses no due slots. Adaptive limits stay within configured bounds. | `Admission.lean`, `Refill.lean`, `Timing.lean` for scaled decimal units, ordered base-64 slots and arbitrary control signals | `DeadlineIT`, `DispatchIT`, `TimingWheelTest`, `AdaptiveConcurrencyTest` |
| A join waits for every input, honors all required routes and skips unreachable paths. Completed, owned compensations unwind once in reverse topological order when they succeed. | `Orchestration.lean` over arbitrary edge lists and distinct topological orders | `PlannerTest`, `WorkflowIT`, `SimulationTest` |
| A saved revision equals forward replay. Later commits cannot leak into a fork; nested forks inherit only forward receipts through the cut. | `Recovery.lean` over arbitrary sparse histories | `HistoryIT`, `AtomicityIT` |
| Conflicting latest-version requests pin only the winner; retry after lost acknowledgement returns the same ID. | `Publication.tla` with two catalogs, one key, one rollback and one lost reply per client. Omitting losing-pin cleanup leaves an unused definition. | `AdmissionRaceIT`, `WorkflowIT`, `EnlistmentIT` |
| The same initial machine and pure callbacks give the same finite event trace, including newly scheduled ties. A partition at a heartbeat tick excludes that renewal. | `Replay.lean` for non-wrapping ticket sequences and positive heartbeat periods | `SimulationTest` |
| A foreign run behaves like a missing run, even on a matching validator. Revision cursors do not skip or repeat entries. | `Isolation.lean`, `Isolation.tla` over two tenants, two shared keys, three runs and two revisions. Checking the validator first leaks existence. | `TenantRunsIT`, `scripts/e2e` |

Lean proves properties of the stated models, not compiled Java or PostgreSQL. TLC exhausts the configured finite state spaces, not all deployments. The models assume atomic database writes, fresh post-lock snapshots, unique fences, a monotone database clock and consistent definitions. Fair progress assumes continued service, eventual lock release and bounded faults. A partitioned worker may keep running after a watchdog interrupt. A crash after sending a remote request but before committing its result can duplicate that request; only the database effect is fenced. The outbox model assumes the application also keys its outbox by run ID.

## Observability and measurements

```sh
scripts/init-local
DURQUE_TRACING_ENABLED=true docker compose --env-file .durque/local/.env --profile observability up --build --wait
```

Inspect [Grafana](http://127.0.0.1:3000/d/durque) as `admin` with `DURQUE_GRAFANA_PASSWORD` from the private `.env`, [Prometheus targets](http://127.0.0.1:9090/targets) and [Jaeger traces](http://127.0.0.1:16686). Jaeger and Prometheus are ephemeral and their loopback UIs are for trusted development hosts. Stop with `docker compose --env-file .durque/local/.env --profile observability down`.

`engine.queueSnapshot()` reports due and delayed ready steps, active and expired physical leases and the oldest due age. These are shared database totals, not per-JVM counters. Paused ready work is excluded; leases remain visible. The runtime samples on demand and reports unavailable gauges as `NaN`. Only a W3C `traceparent` crosses the durable queue, not baggage. Each traced attempt, including a remote retry, inherits the submitting span.

```sh
scripts/benchmark engine 500       # two embedded pools, 8 tenants, 16 outstanding
scripts/benchmark engine idle 20   # one embedded worker, 25 ms idle between runs
scripts/benchmark compare 2000 1 3 # runs, steps (1 or 3), trials
scripts/benchmark compare 2000 3 4 durque durque-local dbos dbos-queue
scripts/benchmark history 50000    # latest and as-of reads with deep checkpoint history
scripts/benchmark jmh PlannerBenchmark -p width=8 -prof gc -f 1 -wi 1 -w 100ms -i 1 -r 100ms
scripts/benchmark jmh TimerBenchmark -f 1 -wi 2 -i 3 -w 100ms -r 100ms
DURQUE_BENCH_USERS=2 DURQUE_BENCH_RAMP_SECONDS=1 scripts/benchmark gatling
```

`engine` and `history` each start a disposable native PostgreSQL database. Engine throughput includes submission and drain; run percentiles use database creation and final revision timestamps for successful one-step flows. Idle throughput includes the deliberate gap; latency does not. History seeds consistent checkpoint deltas outside the timed section, warms both readers and validates every result. Its 20-sample p99 is the worst observation.

`compare` runs each trial in a fresh JVM and native PostgreSQL cluster, rotating execution order. It uses one producer, a 20-connection pool, up to 16 outstanding workflows, and 1,000 warmups per trial. Every stage appends its index to the previous result in Java. Throughput includes submission and drain. Latency runs from before submission until a separate session observes terminal state, including the observer's 250 µs polling delay and query time. The driver checks PostgreSQL durability settings and validates committed results and step counts before printing timings.

- `durque`: one scheduled DAG node per stage, two embedded pools, eight execution slots each, eight tenants, full run history.
- `durque-local`: the same pools, tenants and Java operations under one lease. The driver checks intermediate checkpoint receipts against history and verifies the final output. Included by default in the three-stage comparison.
- `dbos` and `dbos-queue`: DBOS Java 1.4.0 `startWorkflow` with a durable `runStep` per stage, either direct or through a registered queue with a 1 ms polling interval.
- `raw`: a logged PostgreSQL queue with `FOR UPDATE SKIP LOCKED`, 16 consumers and one commit per stage. It holds the row lock while running Java and keeps only the latest output. This measures the cost of orchestration, not equivalent recovery or scheduling guarantees.

JMH measures in-memory planning or timer operations, not queue throughput. Gatling submits distinct orders to `DURQUE_BENCH_URL` (default `http://127.0.0.1:8080`) with `.durque/local/benchmark.token`, or an absolute `DURQUE_BENCH_TOKEN_FILE`. Use an isolated HTTPS or loopback HTTP origin. The completion group includes polling; idempotent replays and cursor checks follow it. Reports go to `durque-benchmarks/target/gatling/`. Short runs are comparisons, not capacity estimates. Hold worker count, data distribution, poll interval, hardware and offered load fixed.
