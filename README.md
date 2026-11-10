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

