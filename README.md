# durque

Run durable Java workflows on PostgreSQL, inside the same Spring Boot process that writes your business data. Add more JVMs to share execution. The REST server is a runnable example, not a required coordinator.

**Java 27 · Spring Boot 4.2 · PostgreSQL 18+**. No preview flags. The SDK uses JDBC; Flyway manages its own `durque` schema.

## Try the order workflow

With Docker Compose v2 or newer:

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

Assuming an application table `orders(id text primary key, method text)`, inject `io.durque.spring.DurqueClient` into a Spring service. Calling `client.submit(new Submission("store", "dispatch", 1, orderId, orderId))` inside the same JDBC `@Transactional` method as the insert makes both visible at commit, or neither on rollback. An unrelated active transaction is rejected. With no transaction, the client opens one.

Without Spring, depend on `io.durque:durque-postgres` and supply a connection pool:

```java
var engine = new io.durque.postgres.Durque(dataSource, java.util.List.of(dispatch()));
try (var worker = engine.start(io.durque.WorkerConfig.defaults("node-a"))) {
    var id = engine.submit(new io.durque.Submission("store", "dispatch", 1, "sale-42", "42"));
    // Keep the worker alive for the lifetime of the application.
    var run = engine.find(id).orElseThrow();
}
```

Use `engine.submit(connection, request)` to join a caller-managed JDBC transaction with autocommit off. Commit or roll it back yourself. Close workers before closing the pool. For custom runtimes the low-level API separates `claim`, `heartbeat`, `invoke`, `complete`, `fail` and `reconcile`.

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

Tenant rows store weighted deficit and rotation position. Each rotation earns the tenant's weight; `.cost(n)` consumes deficit. Quotas count live physical attempts across JVMs. Rows locked by another dispatcher can be skipped, so weights control service over time, not strict admission order. `.bucket("carrier")` consumes one global token per attempt, including a hedge. An unconfigured bucket blocks its steps. The example admits a burst of 20, then replenishes five per second.

Each JVM uses virtual threads, a bounded adaptive limit driven by observed errors and latency, and `worker.healthy(false)` to constrain new admissions during downstream trouble. `.delay(duration)` and retry deadlines persist in PostgreSQL. Local hierarchical timing wheels wake workers and renew leases; polling discovers work submitted elsewhere. Database time decides eligibility. `.speculateAfter(duration)` allows one redundant attempt in the same logical round. Use it only for repeatable work; the first valid success wins.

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

Run from the repository root. Set `JAVA_HOME` to JDK 27. The checked-in wrapper pins Maven and the distribution checksum. Native PostgreSQL 18+ server tools, `psql` and Python 3 are required for the packaged E2E harness. It uses loopback, disposable credentials and separate databases.

```sh
scripts/lint                         # ShellCheck, actionlint, Python syntax, Compose
./mvnw spotless:apply               # format Java after changes
scripts/verify                       # Testcontainers integration + native packaged E2E
scripts/with-postgres scripts/verify # alternative: no Docker daemon needed
```

`verify` enforces compiler warnings, formatting and Checkstyle, runs unit and PostgreSQL tests, then drives two packaged JVMs over HTTP. The E2E harness checks restart persistence, branch output, SQL effects, compensation, history, forks, conflicts and metrics. `ChaosIT` kills a separate worker process, terminates database sessions, cuts TCP connections and races duplicate deliveries. `FencingSchedulesIT` explores 72 feasible serial schedules of two deliveries, expiry, failure, completion and replay against PostgreSQL. It is a bounded check, not proof for arbitrary interleavings.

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

## Observability and measurements

```sh
DURQUE_TRACING_ENABLED=true docker compose --profile observability up --build --wait
```

Inspect the [Grafana dashboard](http://127.0.0.1:3000/d/durque), [Prometheus targets](http://127.0.0.1:9090/targets) and [Jaeger traces](http://127.0.0.1:16686). Jaeger is in-memory. `/actuator/health` and `/actuator/prometheus` are served on the API port. Micrometer timers record attempt duration by workflow, step, result and execution mode; worker gauges report active attempts and the current limit. The starter uses the host observation registry. Stop the optional stack with `docker compose --profile observability down`.

```sh
scripts/benchmark jmh -p width=8 -f 1 -wi 1 -w 100ms -i 1 -r 100ms
DURQUE_BENCH_USERS=2 DURQUE_BENCH_RAMP_SECONDS=1 scripts/benchmark gatling
```

JMH measures one in-memory fan-in or fan-out decision, not queue throughput. Gatling submits distinct real orders to `DURQUE_BENCH_URL` (default `http://127.0.0.1:8080`) and checks committed outcomes. Use an isolated database. The group includes polling delay; per-request HTTP latency does not measure workflow duration. Reports go to `durque-benchmarks/target/gatling/`. The short commands are smoke runs, not capacity estimates. Keep worker count, data distribution, poll interval, database hardware and load fixed for comparisons.
