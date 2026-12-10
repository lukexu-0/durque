# durque

Run durable Java workflows on PostgreSQL, inside the same Spring Boot process that writes your business data. Add more JVMs to share execution. The REST server is a runnable example, not a required coordinator.

**Java 27 · Spring Boot 4.2 · PostgreSQL 18+**. No preview flags. The SDK uses JDBC; Flyway manages its own `durque` schema.

## Try the order workflow

With Docker Compose v2, `curl` and `jq`:

```sh
docker compose up --build --wait
base=http://127.0.0.1:8080/api/v1
id=$(curl -fsS "$base/runs" -H 'Content-Type: application/json' \
  -d '{"tenant":"store","workflow":"order","version":1,"key":"sale-42","input":"parcel"}' | jq -r .id)
curl -fsS "$base/runs/$id" | jq
curl -fsS "$base/runs/$id/history" | jq
```

The API and a second worker share one database. `reserve` and `route` can run together. Approval unlocks either `ship` or `pickup`; `confirm` waits for the join and a 150 ms durable delay. Resubmit the same request to get the original ID. Use a **new key** with input `pickup` for collection or `decline` to exercise the release compensation. To inspect the application effect independently:

```sh
docker compose exec postgres psql -U postgres -d durque \
  -c 'SELECT run_id, order_id, state FROM order_demo.reservations'
```

`docker compose down` retains the database volume. The demo has no authentication. Its API, administrative operations, stored inputs and history are for trusted callers only. Keep the loopback bindings; use authentication, tenant authorization, transport security and separate secrets before exposing it elsewhere.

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

Submit **before** commit. Spring's raw `TransactionSynchronization.afterCommit()` can still expose a bound connection with no commit left. Start a fresh transaction for work triggered after commit, or use a transactional outbox.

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

## Execution contract

- **Delivery is at least once.** Actions run outside the transaction and can overlap after a partition, lease loss or explicit speculation. Put application SQL in `withEffect`, never in the speculative computation. Durque locks the run, validates the current worker, fence and database deadline, and commits the winning effect, output, successor decisions and history in one transaction. A losing completion returns `false` without calling its effect. Effects must not commit, roll back or close the supplied connection. Keep them short.
- **External services are not part of PostgreSQL.** Pass `ctx.idempotencyKey()` to an idempotent endpoint or write an outbox entry in the effect. The key is stable across attempts and distinct for compensation. A remote service that ignores the key can see duplicates. A lost database acknowledgement is not proof of rollback.
- **Submission** is keyed by `(tenant, key)`. Changing the payload, workflow, pinned version or fork origin conflicts. Version `0` resolves to the highest version registered on the submitting JVM on first use only. An existing key keeps its original version.
- **Recovery** uses heartbeats and database time. Expired attempts are reconciled during claims or explicitly with `reconcile(limit)`. `ctx.save("page-42", write)` atomically commits an intermediate effect and a unique progress token. On retry, read `ctx.checkpoint()` and resume. Repeating an old token neither reapplies its write nor rewinds progress. A distinct token represents new work. Intermediate writes are disallowed for speculative forward steps.
- **Graph rules:** every incoming edge must settle. `.when(parent, route)` adds an edge and requires that exact successful route; multiple conditions are ANDed. Unconditional joins ignore skipped branches when another predecessor succeeded. An entirely skipped subtree stays skipped. `ctx.outputs()` contains successful direct dependencies, plus the step's original result during compensation.
- **Failures:** `.retry(n, initialBackoff)` counts the original attempt and uses capped exponential backoff. Exhaustion cancels unfinished work and revokes its leases. Completed steps with `.compensate(action)` unwind in reverse topological order, one at a time. Compensation has its own retry budget. `COMPENSATION_FAILED` requires intervention. Intermediate checkpoint effects of an unfinished step are already committed and need their own business recovery policy.
- **Deployments:** persisted runs are pinned to workflow name, version and a graph fingerprint. The digest includes revision and declared options, not Java bytecode. Bump the version for changed handlers and use `.revision(...)` to identify handler semantics. Deploy workers serving both versions before switching producers. Retire old code only after old runs and compensations drain. Workers skip unknown fingerprints; a mismatched definition cannot publish new runs under an existing version.

## Scheduling

The Spring starter starts a worker when a `DataSource` and workflows are present. Set `durque.worker.enabled=false` for a submission-only process. Worker properties under `durque.worker` include `id`, `min-concurrency` (2), `max-concurrency` (32), `lease` (30s), `poll-interval` (200ms) and `target-latency` (500ms). Pool shutdown drains admitted actions; set timeouts on external calls. Allow connection headroom for heartbeats and foreground application work.

```java
engine.configureTenant("store", new io.durque.TenantPolicy(3, 12));
engine.configureBucket("carrier", new io.durque.BucketPolicy(20, 5.0));
```

Tenant rows store weighted deficit and rotation position. Each rotation earns the tenant's weight; `.cost(n)` consumes deficit. A contended dispatcher turn is not a free pass for a lower-weight tenant. Busy run rows and renewing tenants can be bypassed. Quotas count live physical attempts across JVMs; reducing a quota does not revoke existing work. `.bucket("carrier")` consumes one global token per attempt, including a hedge. An unconfigured bucket blocks its steps. The example admits a burst of 20, then replenishes five per second.

Each JVM uses virtual threads, a bounded adaptive limit driven by errors and latency, and `worker.healthy(false)` to constrain new admissions. `.delay(duration)` and retry deadlines persist in PostgreSQL. The local hierarchical timing wheel drives wakeups and renewals. A successful standalone submission or fork signals idle workers on the same engine **after commit**. Polling discovers caller-owned commits and submissions from other JVMs. Database time decides eligibility; lease budgets use whole milliseconds. `.speculateAfter(duration)` allows one redundant attempt per logical round. Only use it for repeatable work.

## Inspect, replay and fork

`engine.history(id)` lists ordered revisions starting at 1. `engine.at(id, revision)` reconstructs an immutable view from the run header and step deltas. `engine.fork(id, revision, newKey)` creates a separate execution at a running or successful revision. It retains completed outputs and saved progress, resets outstanding attempts and does not inherit compensation rights over the parent's work. A completed fork does not replay effects. Fork before failure, not during compensation.

**A fork is not a database restore or a sandbox.** It neither copies nor undoes business rows. Remaining actions run against the configured services with new idempotency keys. Treat history, error messages and checkpoint tokens as sensitive; plan retention and backups for the application and `durque` schemas together.

| HTTP endpoint | Contract |
| --- | --- |
| `POST /api/v1/runs` | `{tenant, workflow, version, key, input}` → `202 {id}`; `input` is text |
| `GET /api/v1/runs/{id}` | Current run and steps |
| `GET /api/v1/runs/{id}/history` | Ordered transition log |
| `GET /api/v1/runs/{id}/revisions/{revision}` | Historical view |
| `POST /api/v1/runs/{id}/forks` | `{revision, key}` → `202 {id}` |
| `PUT /api/v1/tenants/{name}` | `{weight, maxInFlight}` → `204` |
| `PUT /api/v1/buckets/{name}` | `{capacity, tokensPerSecond}` → `204` |

Invalid JSON or options return `400`, missing runs/definitions/revisions `404`, conflicting keys `409`, and store failures `503`. For an uncertain submission, retry with the same key and payload.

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

`verify` enforces compiler warnings, formatting and Checkstyle. It then starts a producer-only JVM and a worker-only JVM concurrently on an empty database, checks committed business rows, and restarts a combined JVM to replay and fork. `smoke-compose` tests the packaged JAR with restricted database roles in a separate project on a random loopback port. CI retains the JAR and its SHA-256 checksum.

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

`scripts/prove` checks the [Lean theorems and TLA+ models](verification/) on JDK 27. On Linux x86-64 and macOS arm64 it downloads checksum-pinned TLC 1.8.0 and Lean 4.37.1 under `.durque/` (about 690 MB compressed; `curl`, `shasum`, `tar` and `zstd` required). Set `LEAN` to an installed executable to skip the Lean download. TLC also runs five deliberately broken configurations. Each must violate its **specific** invariant; traces are kept in `.durque/counterexamples/`.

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

Lean proves properties of the stated models, not compiled Java or PostgreSQL. TLC exhausts the configured finite state spaces, not all deployments. The models assume atomic database writes, fresh post-lock snapshots, unique fences, a monotone database clock and consistent definitions. Fair progress assumes continued service, eventual lock release and bounded faults. A partitioned worker may keep running after a watchdog interrupt. A crash after sending a remote request but before committing its result can duplicate that request; only the database effect is fenced. The outbox model assumes the application also keys its outbox by run ID.

## Observability and measurements

```sh
DURQUE_TRACING_ENABLED=true docker compose --profile observability up --build --wait
```

Inspect the [Grafana dashboard](http://127.0.0.1:3000/d/durque), [Prometheus targets](http://127.0.0.1:9090/targets) and [Jaeger traces](http://127.0.0.1:16686). Jaeger is in-memory. `/actuator/health` and `/actuator/prometheus` are served on the API port. Micrometer measures durations, outcomes, active attempts and adaptive limits. The starter uses the host observation registry. Only a W3C `traceparent` crosses the durable queue, not baggage. Each attempt, including a retry on another JVM, is a child of its submitting span. Stop the optional stack with `docker compose --profile observability down`.

```sh
scripts/benchmark engine 500       # two embedded pools, 8 tenants, 16 outstanding
scripts/benchmark engine idle 20   # one embedded worker, 25 ms idle between runs
scripts/benchmark history 50000    # latest and as-of reads with deep checkpoint history
scripts/benchmark jmh PlannerBenchmark -p width=8 -prof gc -f 1 -wi 1 -w 100ms -i 1 -r 100ms
scripts/benchmark jmh TimerBenchmark -f 1 -wi 2 -i 3 -w 100ms -r 100ms
DURQUE_BENCH_USERS=2 DURQUE_BENCH_RAMP_SECONDS=1 scripts/benchmark gatling
```

`engine` and `history` each start a disposable native PostgreSQL database. Engine throughput includes submission and drain; run percentiles use database creation and final revision timestamps for successful one-step flows. Idle throughput includes the deliberate gap; latency does not. History seeds consistent checkpoint deltas outside the timed section, warms both readers and validates every result. Its 20-sample p99 is the worst observation.

JMH measures in-memory planning or timer operations, not queue throughput. Gatling submits distinct orders to `DURQUE_BENCH_URL` (default `http://127.0.0.1:8080`) and checks committed outcomes; use an isolated database. Its group time includes polling. Reports go to `durque-benchmarks/target/gatling/`. Short runs are comparisons, not capacity estimates. Hold worker count, data distribution, poll interval, hardware and offered load fixed.
