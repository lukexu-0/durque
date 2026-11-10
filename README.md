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

