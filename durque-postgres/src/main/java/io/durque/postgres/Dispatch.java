package io.durque.postgres;

import io.durque.BucketPolicy;
import io.durque.StepContext;
import io.durque.TenantPolicy;
import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;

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

    record Delivery(Lease lease, Instant requested, String traceParent, StepContext inputs) {}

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

    static List<Delivery> claim(
            Connection c, Catalog catalog, String worker, Duration lease, int capacity)
            throws SQLException {
        var queue = new DispatchQueue();
        while (true) {
            var jobs = queue.next(c, catalog, capacity);
            if (jobs.isEmpty()) {
                return List.of();
            }
            var job = jobs.getFirst();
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
            long balance = jobs.size() == 1 ? queue.settlePeers(c) : 0;
            var started = start(c, jobs, worker, lease, primaryExpiry, balance);
            if (started.size() != jobs.size()) {
                // The quota changed before the turn lock, or an eligible primary expired.
                // The transaction owns only this claim; unwind every speculative debit.
                c.rollback();
                capacity = 1;
                continue;
            }
            return started;
        }
    }

    // Both admission paths have already reserved the tenant, run and step rows.
    // Persist the lease and its audit revision in the same statement.
    private static final String ISSUE =
            """
            , delta AS (
                UPDATE durque.steps s SET
                    status = CASE WHEN s.status = 'COMPENSATION_READY' THEN 'COMPENSATING' ELSE 'RUNNING' END,
                    attempt = s.attempt + CASE WHEN s.status = 'RUNNING' THEN 0 ELSE 1 END,
                    due_at = NULL,
                    hedge_at = CASE WHEN s.status = 'READY'
                                    THEN m.tick + s.speculate_ms * interval '1 millisecond' END
                FROM entitled j CROSS JOIN moment m
                WHERE s.run_id = j.run_id AND s.name = j.name
                  AND m.tick < coalesce(?::timestamptz, 'infinity'::timestamptz)
                -- Use the locked version, not a fresh join against the statement's old
                -- snapshot: a primary can move from RUNNING to READY before we lock it.
                RETURNING s.*, OLD.status AS prior, j.tenant, j.pos, m.tick
            ), started AS (
                INSERT INTO durque.attempts
                    (run_id, step, attempt, worker, speculative, compensating, status, started_at, expires_at, tenant)
                SELECT run_id, name, attempt, ?, prior = 'RUNNING', prior = 'COMPENSATION_READY',
                       'ACTIVE', tick, tick + ? * interval '1 millisecond', tenant
                FROM delta ORDER BY pos RETURNING *
            ), bumped AS (
                UPDATE durque.runs r SET revision = revision + 1, updated_at = clock_timestamp()
                FROM started a WHERE r.id = a.run_id
                RETURNING r.id, r.revision, r.updated_at, r.status, r.input, r.fingerprint,
                          a.speculative, a.step, a.worker
            ), header AS (
                INSERT INTO durque.history (run_id, revision, at, status, event, step, detail)
                SELECT id, revision, updated_at, status,
                       CASE WHEN speculative THEN 'SPECULATED' ELSE 'CLAIMED' END, step, worker
                FROM bumped RETURNING run_id, revision
            ), saved AS (
            """
                    + Runs.SAVE_DELTA
                    + """
                    )
                    """;

    // Every admission writes its tenant. Matching xmin after locking excludes an admission
    // or policy change invisible to this snapshot. No expired slot at the snapshot boundary
    // means a concurrent renewal can only extend a slot we already counted. Otherwise we
    // must reconcile and recheck capacity in a new snapshot under the tenant lock.
    private static final String WINDOW =
            """
            WITH choices AS MATERIALIZED (
            """
                    + DispatchQueue.WINDOW
                    + """
                    ), permitted AS MATERIALIZED (
                        SELECT current_setting('transaction_isolation') = 'read committed'
                           AND NOT EXISTS (SELECT FROM durque.attempts
                                           WHERE status = 'ACTIVE' AND expires_at <= statement_timestamp())
                           AND NOT EXISTS (SELECT FROM choices WHERE unchanged IS NOT TRUE OR bypass
                                           OR credit <> cost OR bucket IS NOT NULL OR hedge) AS ok
                    ), jobs AS MATERIALIZED (
                        SELECT tenant, id AS run_id, name, workflow, version, traceparent, turn AS pos,
                               nextval('durque.turns') AS next_turn
                        FROM choices WHERE (SELECT ok FROM permitted)
                        ORDER BY turn
                    ), moment AS MATERIALIZED (SELECT clock_timestamp() AS tick),
                    entitled AS (
                        UPDATE durque.tenants t SET deficit = 0, turn = j.next_turn
                        FROM jobs j WHERE t.name = j.tenant RETURNING j.*
                    )
                    """
                    + ISSUE
                    + """
                    SELECT p.ok, j.run_id, j.workflow, j.version, j.name, j.traceparent,
                           a.attempt, a.fence, a.speculative, a.compensating, a.expires_at,
                           j.tenant, b.input, h.event, h.step AS parent, s.output
                    FROM permitted p LEFT JOIN jobs j ON true LEFT JOIN started a USING (run_id)
                    LEFT JOIN bumped b ON b.id = j.run_id AND b.fingerprint = ANY(?::text[])
                    LEFT JOIN LATERAL (
                        SELECT event, step FROM durque.history
                        WHERE run_id = b.id AND revision = b.revision - 1 LIMIT 1
                    ) h ON true
                    LEFT JOIN LATERAL (
                        SELECT output FROM durque.steps
                        WHERE run_id = b.id AND name = h.step AND h.event = 'SUCCEEDED' LIMIT 1
                    ) s ON true
                    ORDER BY j.pos
                    """;

    // null means there were no writes and the general scheduler must arbitrate.
    static List<Delivery> window(
            Connection c,
            Catalog catalog,
            String worker,
            Duration lease,
            int capacity,
            Durque preload)
            throws SQLException {
        var requested = WorkerTimers.now();
        return Db.query(
                c,
                WINDOW,
                rows -> {
                    rows.next();
                    if (!rows.getBoolean("ok")) {
                        return null;
                    }
                    if (rows.getString("name") == null) {
                        return List.of();
                    }
                    var deliveries = new ArrayList<Delivery>(Math.min(capacity, 8));
                    do {
                        var granted =
                                grant(
                                        rows,
                                        rows.getObject("run_id", UUID.class),
                                        rows.getString("workflow"),
                                        rows.getInt("version"),
                                        rows.getString("name"),
                                        worker);
                        var inputs = preload == null ? null : inputs(rows, granted, preload);
                        deliveries.add(
                                new Delivery(
                                        granted, requested, rows.getString("traceparent"), inputs));
                    } while (rows.next());
                    return deliveries;
                },
                catalog.fingerprints(),
                DispatchQueue.EMPTY,
                DispatchQueue.EMPTY,
                0L,
                capacity,
                null,
                worker,
                lease.toMillis(),
                preload == null ? DispatchQueue.EMPTY : catalog.chains());
    }

    // A freshly submitted chain has no checkpoint, and the only step that can release
    // a successor is its sole parent. Forks, retries and compensation reload from storage.
    private static StepContext inputs(ResultSet rows, Lease lease, Durque engine)
            throws SQLException {
        if (lease.compensating() || lease.attempt() != 1) {
            return null;
        }
        Map<String, String> outputs =
                switch (rows.getString("event")) {
                    case "SUBMITTED" -> Map.of();
                    case "SUCCEEDED" -> Map.of(rows.getString("parent"), rows.getString("output"));
                    case null, default -> null;
                };
        if (outputs == null) {
            return null;
        }
        return new StepContext(
                lease.runId(),
                rows.getString("tenant"),
                rows.getString("input"),
                lease.step(),
                lease.attempt(),
                lease.fence(),
                false,
                outputs,
                null,
                (progress, effect) -> engine.checkpoint(lease, progress, effect));
    }

    private static Lease grant(
            ResultSet rs, UUID id, String workflow, int version, String name, String worker)
            throws SQLException {
        return new Lease(
                id,
                workflow,
                version,
                name,
                rs.getInt("attempt"),
                rs.getLong("fence"),
                worker,
                rs.getBoolean("speculative"),
                rs.getBoolean("compensating"),
                Db.instant(rs, "expires_at"));
    }

    private static final String START =
            """
            WITH moment AS MATERIALIZED (SELECT clock_timestamp() AS tick),
            jobs AS MATERIALIZED (
                SELECT j.*, CASE WHEN ? THEN nextval('durque.turns') END AS next_turn
                FROM unnest(?::text[], ?::uuid[], ?::text[]) WITH ORDINALITY j(tenant, run_id, name, pos)
                ORDER BY pos LIMIT ?
            ), entitled AS (
                UPDATE durque.tenants t SET deficit = ?, turn = coalesce(j.next_turn, t.turn)
                FROM jobs j WHERE t.name = j.tenant
            """
                    + DispatchQueue.CAPACITY
                    + " RETURNING j.*)"
                    + ISSUE
                    + """
                    SELECT j.pos, a.attempt, a.fence, a.speculative, a.compensating, a.expires_at
                    FROM started a JOIN jobs j USING (run_id) ORDER BY j.pos
                    """;

    private static List<Delivery> start(
            Connection c,
            List<DispatchQueue.Job> jobs,
            String worker,
            Duration lease,
            Instant primaryExpiry,
            long balance)
            throws SQLException {
        var tenants = new String[jobs.size()];
        var runs = new UUID[jobs.size()];
        var names = new String[jobs.size()];
        for (int i = 0; i < jobs.size(); i++) {
            var job = jobs.get(i);
            tenants[i] = job.tenant();
            runs[i] = job.runId();
            names[i] = job.name();
        }
        // Anchor the watchdog here, not before pool checkout, recovery or waiting for credit.
        var requested = WorkerTimers.now();
        return Db.list(
                c,
                START,
                rs -> {
                    var job = jobs.get(rs.getInt("pos") - 1);
                    var granted =
                            grant(
                                    rs,
                                    job.runId(),
                                    job.workflow(),
                                    job.version(),
                                    job.name(),
                                    worker);
                    return new Delivery(granted, requested, job.traceParent(), null);
                },
                balance == 0,
                tenants,
                runs,
                names,
                jobs.size(),
                balance,
                primaryExpiry,
                worker,
                lease.toMillis());
    }
}
