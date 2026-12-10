package io.durque.postgres;

import io.durque.BucketPolicy;
import io.durque.TenantPolicy;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.NoSuchElementException;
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

    static void pause(Connection c, String tenant, boolean paused) throws SQLException {
        // This update serializes with the tenant turn lock, not with individual runs.
        if (Db.update(c, "UPDATE durque.tenants SET paused = ? WHERE name = ?", paused, tenant)
                == 0) {
            throw new NoSuchElementException("Unknown tenant");
        }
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
                    tokens = least(excluded.capacity, b.capacity, b.tokens +
                        greatest(0, extract(epoch FROM excluded.updated_at - b.updated_at))
                        * b.tokens_per_second),
                    updated_at = greatest(b.updated_at, excluded.updated_at),
                    capacity = excluded.capacity, tokens_per_second = excluded.tokens_per_second
                """,
                name,
                policy.capacity(),
                BigDecimal.valueOf(policy.tokensPerSecond()),
                policy.capacity());
    }

    record Delivery(Lease lease, Instant requested, String traceParent) {}

    private static boolean reserve(Connection c, String name) throws SQLException {
        // Lock before measuring elapsed time. The earlier queue predicate is only a hint:
        // a competing dispatcher may have used the last token in the meantime.
        return Db.update(
                        c,
                        """
                        WITH locked AS MATERIALIZED (
                            SELECT * FROM durque.buckets WHERE name = ? FOR UPDATE SKIP LOCKED
                        ), balance AS MATERIALIZED (
                            SELECT b.name, m.tick AS measured_at,
                        """
                                + DispatchQueue.REFILLED
                                + """
                                           AS available
                                    FROM locked b CROSS JOIN LATERAL (SELECT greatest(b.updated_at, clock_timestamp()) AS tick) m
                                )
                                UPDATE durque.buckets b SET tokens = available - 1, updated_at = measured_at
                                FROM balance WHERE balance.name = b.name AND available >= 1
                                """,
                        name)
                == 1;
    }

    static boolean heartbeat(Connection c, Lease lease, String fingerprint, Duration duration)
            throws SQLException {
        // A renewal cannot become visible after a dispatcher has already reused the old slot.
        // Multiple heartbeats share the tenant lock; admission needs FOR NO KEY UPDATE.
        return Db.update(
                        c,
                        """
                        WITH tenant AS MATERIALIZED (
                            SELECT t.name FROM durque.tenants t JOIN durque.runs r ON r.tenant = t.name
                            WHERE r.id = ? AND r.version = ? AND r.fingerprint = ? FOR SHARE OF t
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
                        lease.version(),
                        fingerprint,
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

    static Optional<Delivery> claim(Connection c, Catalog catalog, String worker, Duration lease)
            throws SQLException {
        var queue = new DispatchQueue();
        while (true) {
            var round = queue.next(c, catalog);
            if (round.isEmpty()) {
                return Optional.empty();
            }
            var job = round.get();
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
            if (job.bucket() != null && !reserve(c, job.bucket())) {
                queue.skipBucket(job.bucket());
                continue;
            }
            long balance = queue.settlePeers(c);
            var started = start(c, job, worker, lease, primaryExpiry, balance);
            if (started.isEmpty()) {
                // The quota changed before the turn lock, or an eligible primary expired.
                // The transaction owns only this claim; unwind every speculative debit.
                c.rollback();
                continue;
            }
            Runs.record(c, job.runId(), job.hedge() ? "SPECULATED" : "CLAIMED", job.name(), worker);
            return started;
        }
    }

    private static Optional<Delivery> start(
            Connection c,
            DispatchQueue.Job job,
            String worker,
            Duration lease,
            Instant primaryExpiry,
            long balance)
            throws SQLException {
        // Anchor the watchdog here, not before pool checkout, recovery or waiting for credit.
        var requested = WorkerTimers.now();
        return Db.one(
                c,
                """
                WITH moment AS MATERIALIZED (SELECT clock_timestamp() AS tick),
                entitled AS (
                    UPDATE durque.tenants t SET deficit = ?,
                        turn = CASE WHEN ? THEN nextval('durque.turns') ELSE turn END
                    WHERE t.name = ?
                """
                        + DispatchQueue.CAPACITY
                        + """
                            RETURNING t.name
                        ),
                        started AS (
                            INSERT INTO durque.attempts
                                (run_id, step, attempt, worker, speculative, compensating, status, started_at, expires_at, tenant)
                            SELECT s.run_id, s.name, s.attempt + CASE WHEN s.status = 'RUNNING' THEN 0 ELSE 1 END,
                                   ?, s.status = 'RUNNING', s.status = 'COMPENSATION_READY', 'ACTIVE', m.tick,
                                   m.tick + ? * interval '1 millisecond', entitled.name
                            FROM durque.steps s CROSS JOIN moment m CROSS JOIN entitled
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
                        new Delivery(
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
                                        Db.instant(rs, "expires_at")),
                                requested,
                                job.traceParent()),
                balance,
                balance == 0,
                job.tenant(),
                worker,
                lease.toMillis(),
                job.runId(),
                job.name(),
                primaryExpiry);
    }
}
