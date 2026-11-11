package io.durque.postgres;

import io.durque.BucketPolicy;
import io.durque.TenantPolicy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

final class Dispatch {
    private Dispatch() {}

    static void tenant(Connection c, String name, TenantPolicy policy) throws SQLException {
        Db.update(
                c,
                """
                INSERT INTO durque.tenants AS t (name, weight, max_in_flight) VALUES (?, ?, ?)
                ON CONFLICT (name) DO UPDATE SET
                    deficit = CASE WHEN t.weight = excluded.weight THEN t.deficit ELSE 0 END,
                    weight = excluded.weight, max_in_flight = excluded.max_in_flight
                """,
                name,
                policy.weight(),
                policy.maxInFlight());
    }

    static void bucket(Connection c, String name, BucketPolicy policy) throws SQLException {
        // Settle elapsed time at the previous rate and capacity. Reapplying configuration
        // (for example, at JVM startup) must not be a way to bypass the shared budget.
        Db.update(
                c,
                """
                INSERT INTO durque.buckets AS b (name, capacity, tokens_per_second, tokens, updated_at)
                VALUES (?, ?, ?, ?, clock_timestamp())
                ON CONFLICT (name) DO UPDATE SET
                    tokens = least(excluded.capacity, b.capacity, b.tokens::numeric +
                        greatest(0, extract(epoch FROM excluded.updated_at - b.updated_at))
                        * b.tokens_per_second::numeric),
                    updated_at = greatest(b.updated_at, excluded.updated_at),
                    capacity = excluded.capacity, tokens_per_second = excluded.tokens_per_second
                """,
                name,
                policy.capacity(),
                policy.tokensPerSecond(),
                policy.capacity());
    }

    private record Reservation(double remaining, Instant measuredAt) {}

    private static Optional<Reservation> reserve(Connection c, String name) throws SQLException {
        // Lock before measuring elapsed time. The earlier queue predicate is only a hint:
        // a competing dispatcher may have used the last token in the meantime.
        return Db.one(
                c,
                """
                WITH locked AS MATERIALIZED (
                    SELECT * FROM durque.buckets WHERE name = ? FOR UPDATE SKIP LOCKED
                ), balance AS MATERIALIZED (
                    SELECT m.tick AS measured_at,
                """
                        + DispatchQueue.REFILLED
                        + """
                                   AS available
                            FROM locked b CROSS JOIN LATERAL (SELECT greatest(b.updated_at, clock_timestamp()) AS tick) m
                        )
                        SELECT available - 1 AS remaining, measured_at FROM balance WHERE available >= 1
                        """,
                rs -> new Reservation(rs.getDouble("remaining"), Db.instant(rs, "measured_at")),
                name);
    }

    static boolean heartbeat(Connection c, Lease lease, Duration duration) throws SQLException {
        // A renewal cannot become visible after a dispatcher has already reused the old slot.
        // Multiple heartbeats share the tenant lock; admission needs FOR NO KEY UPDATE.
        return Db.update(
                        c,
                        """
                        WITH tenant AS MATERIALIZED (
                            SELECT t.name FROM durque.tenants t JOIN durque.runs r ON r.tenant = t.name
                            WHERE r.id = ? FOR SHARE OF t
                        ), owned AS MATERIALIZED (
                            SELECT a.fence, a.expires_at FROM durque.attempts a CROSS JOIN tenant
                            WHERE a.fence = ? AND a.worker = ? AND a.run_id = ? AND a.step = ? AND a.attempt = ?
                              AND a.speculative = ? AND a.compensating = ? AND a.status = 'ACTIVE'
                            FOR UPDATE OF a
                        ), pulse AS MATERIALIZED (
                            SELECT fence, expires_at, clock_timestamp() AS tick FROM owned
                        )
                        UPDATE durque.attempts a SET
                            expires_at = greatest(p.expires_at, p.tick + ? * interval '1 millisecond')
                        FROM pulse p WHERE a.fence = p.fence AND p.expires_at > p.tick
                        """,
                        lease.runId(),
                        lease.fence(),
                        lease.worker(),
                        lease.runId(),
                        lease.step(),
                        lease.attempt(),
                        lease.speculative(),
                        lease.compensating(),
                        duration.toMillis())
                == 1;
    }

    static Optional<Lease> claim(Connection c, Catalog catalog, String worker, Duration lease)
            throws SQLException {
        var queue = new DispatchQueue(catalog);
        while (true) {
            var round = queue.next(c);
            if (round.isEmpty()) {
                return Optional.empty();
            }
            var job = round.get().job();
            Instant primaryExpiry = null;
            if (job.hedge()) {
                var primary =
                        Db.one(
                                c,
                                """
                                SELECT expires_at FROM durque.attempts
                                WHERE run_id = ? AND step = ? AND NOT speculative AND status = 'ACTIVE'
                                  AND expires_at > clock_timestamp()
                                FOR UPDATE SKIP LOCKED
                                """,
                                rs -> Db.instant(rs, "expires_at"),
                                job.runId(),
                                job.name());
                if (primary.isEmpty()) {
                    queue.skipHedge(job);
                    continue;
                }
                primaryExpiry = primary.get();
            }
            Reservation reservation = null;
            if (job.bucket() != null) {
                var available = reserve(c, job.bucket());
                if (available.isEmpty()) {
                    queue.skipBucket(job.bucket());
                    continue;
                }
                reservation = available.get();
            }
            // Finish the potentially multi-tenant rotation before starting the lease clock.
            // A hedge must still have a live primary at start, or the credit reservation unwinds.
            var beforeHedge = job.hedge() ? c.setSavepoint() : null;
            round.get().settle(c);
            if (reservation != null) {
                Db.update(
                        c,
                        "UPDATE durque.buckets SET tokens = ?, updated_at = ? WHERE name = ?",
                        reservation.remaining(),
                        reservation.measuredAt(),
                        job.bucket());
            }
            var started = start(c, job, worker, lease, primaryExpiry);
            if (started.isEmpty()) {
                c.rollback(beforeHedge);
                c.releaseSavepoint(beforeHedge);
                queue.skipHedge(job);
                continue;
            }
            Runs.record(c, job.runId(), job.hedge() ? "SPECULATED" : "CLAIMED", job.name(), worker);
            return started;
        }
    }

    private static Optional<Lease> start(
            Connection c,
            DispatchQueue.Job job,
            String worker,
            Duration lease,
            Instant primaryExpiry)
            throws SQLException {
        return Db.one(
                c,
                """
                WITH moment AS MATERIALIZED (SELECT clock_timestamp() AS tick),
                started AS (
                    INSERT INTO durque.attempts
                        (run_id, step, attempt, worker, speculative, compensating, status, started_at, expires_at)
                    SELECT s.run_id, s.name, s.attempt + CASE WHEN s.status = 'RUNNING' THEN 0 ELSE 1 END,
                           ?, s.status = 'RUNNING', s.status = 'COMPENSATION_READY', 'ACTIVE', m.tick,
                           m.tick + ? * interval '1 millisecond'
                    FROM durque.steps s CROSS JOIN moment m
                    WHERE s.run_id = ? AND s.name = ? AND (s.status <> 'RUNNING' OR m.tick < ?::timestamptz)
                    RETURNING *
                )
                UPDATE durque.steps s SET
                    status = CASE WHEN a.compensating THEN 'COMPENSATING' ELSE 'RUNNING' END,
                    attempt = a.attempt, due_at = NULL,
                    hedge_at = CASE WHEN NOT a.speculative AND NOT a.compensating
                                    THEN a.started_at + s.speculate_ms * interval '1 millisecond' END
                FROM started a WHERE s.run_id = a.run_id AND s.name = a.step
                RETURNING a.attempt, a.fence, a.speculative, a.compensating, a.expires_at
                """,
                rs ->
                        new Lease(
                                job.runId(),
                                job.workflow(),
                                job.version(),
                                job.name(),
                                rs.getInt("attempt"),
                                rs.getLong("fence"),
                                worker,
                                rs.getBoolean("speculative"),
                                rs.getBoolean("compensating"),
                                Db.instant(rs, "expires_at"),
                                job.traceParent()),
                worker,
                lease.toMillis(),
                job.runId(),
                job.name(),
                primaryExpiry);
    }
}
