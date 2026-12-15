package io.durque.postgres;

import io.durque.Checkpointer;
import io.durque.EffectException;
import io.durque.LostLeaseException;
import io.durque.SqlEffect;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Only this boundary authorizes business writes. */
final class Attempts {
    private Attempts() {}

    private static final String OWNER =
            """
            WHERE a.fence = ? AND a.run_id = ? AND a.step = ? AND a.worker = ? AND a.attempt = ?
              AND a.speculative = ? AND a.compensating = ? AND r.fingerprint = ?
              AND r.version = ? AND a.status = 'ACTIVE'
            """;

    private static Object[] identity(Lease lease, Workflow workflow) {
        return new Object[] {
            lease.fence(),
            lease.runId(),
            lease.step(),
            lease.worker(),
            lease.attempt(),
            lease.speculative(),
            lease.compensating(),
            workflow.fingerprint(),
            lease.version()
        };
    }

    static StepContext context(Connection c, Workflow workflow, Lease lease, Checkpointer save)
            throws SQLException {
        var row =
                Db.one(
                        c,
                        """
                        SELECT r.tenant, r.input, s.checkpoint, s.output FROM durque.attempts a
                        JOIN durque.runs r ON r.id = a.run_id
                        JOIN durque.steps s ON s.run_id = a.run_id AND s.name = a.step
                        """
                                + OWNER
                                + " AND a.expires_at > clock_timestamp()",
                        rs -> context(c, workflow, lease, save, rs),
                        identity(lease, workflow));
        return row.orElseThrow(() -> lost(lease));
    }

    private static StepContext context(
            Connection c, Workflow workflow, Lease lease, Checkpointer save, ResultSet row)
            throws SQLException {
        var dependencies = workflow.step(lease.step()).dependencies();
        int capacity = dependencies.size() + (lease.compensating() ? 1 : 0);
        Map<String, String> outputs = capacity == 0 ? Map.of() : HashMap.newHashMap(capacity);
        if (!dependencies.isEmpty()) {
            Db.query(
                    c,
                    """
                    SELECT name, output FROM durque.steps
                    WHERE run_id = ? AND name = ANY (?::text[]) AND output IS NOT NULL
                    """,
                    parents -> {
                        while (parents.next()) {
                            outputs.put(parents.getString(1), parents.getString(2));
                        }
                        return null;
                    },
                    lease.runId(),
                    dependencies.toArray(String[]::new));
        }
        if (lease.compensating()) {
            outputs.put(lease.step(), row.getString("output"));
        }
        return new StepContext(
                lease.runId(),
                row.getString("tenant"),
                row.getString("input"),
                lease.step(),
                lease.attempt(),
                lease.fence(),
                lease.compensating(),
                outputs,
                row.getString("checkpoint"),
                save);
    }

    private static LostLeaseException lost(Lease lease) {
        return new LostLeaseException("Lease no longer active: " + lease.fence());
    }

    // Match the immutable fence identity here. Lock the run in its own statement so the next
    // snapshot sees every hedge admitted while we waited, including a newly inserted sibling.
    private static boolean lock(Connection c, Workflow workflow, Lease lease) throws SQLException {
        return Db.one(
                        c,
                        "SELECT r.id FROM durque.runs r JOIN durque.attempts a ON a.run_id = r.id "
                                + OWNER
                                + " FOR NO KEY UPDATE OF r",
                        row -> true,
                        identity(lease, workflow))
                .isPresent();
    }

    // Recheck both mutable facts. A pure lock wait does not cause PostgreSQL to re-evaluate a
    // WHERE predicate, so the wall clock comparison must be outside the materialized row lock.
    private static final String FENCED =
            """
            WITH locked AS MATERIALIZED (
                SELECT fence, run_id, step, compensating, expires_at FROM durque.attempts
                WHERE fence = ? AND status = 'ACTIVE' FOR UPDATE
            ), live AS MATERIALIZED (
                SELECT * FROM locked WHERE expires_at > clock_timestamp()
            )
            """;

    static void checkpoint(
            Connection c, Workflow workflow, Lease lease, String progress, SqlEffect effect)
            throws SQLException {
        Objects.requireNonNull(progress, "progress");
        if (!lock(c, workflow, lease)) {
            throw lost(lease);
        }
        boolean first =
                Db.one(
                                c,
                                FENCED
                                        + """
                                        , receipt AS (
                                            INSERT INTO durque.checkpoints (run_id, step, compensating, token_hash, revision)
                                            SELECT l.run_id, l.step, l.compensating, sha256(convert_to(?::text, 'UTF8')), r.revision + 1
                                            FROM live l JOIN durque.runs r ON r.id = l.run_id ON CONFLICT DO NOTHING RETURNING 1
                                        )
                                        SELECT EXISTS (SELECT FROM receipt) FROM live
                                        """,
                                row -> row.getBoolean(1),
                                lease.fence(),
                                progress)
                        .orElseThrow(() -> lost(lease));
        if (!lease.compensating() && workflow.step(lease.step()).speculateAfter() != null) {
            throw new IllegalStateException(
                    "Intermediate writes require an exclusive, non-speculative step");
        }
        if (first) {
            apply(c, effect);
            Db.update(
                    c,
                    "UPDATE durque.steps SET checkpoint = ? WHERE run_id = ? AND name = ?",
                    progress,
                    lease.runId(),
                    lease.step());
            Runs.record(c, lease.runId(), "CHECKPOINT", lease.step(), null);
        }
    }

    private static void apply(Connection c, SqlEffect effect) {
        if (effect == SqlEffect.NONE) {
            return;
        }
        try {
            EffectConnection.apply(c, effect);
        } catch (SQLException | RuntimeException e) {
            throw new EffectException(e);
        }
    }

    static boolean complete(Connection c, Workflow workflow, Lease lease, StepResult result)
            throws SQLException {
        if (!lock(c, workflow, lease)) {
            return false;
        }
        // Sibling CTEs share a snapshot. Use RETURNING for the subject and read only other
        // steps from the table. A lost fence publishes nothing, including no business effect.
        var states =
                Db.query(
                        c,
                        FENCED
                                + """
                                , finished AS (
                                    UPDATE durque.attempts a SET finished_at = clock_timestamp(),
                                        status = CASE WHEN a.fence = l.fence THEN 'SUCCEEDED' ELSE 'REVOKED' END
                                    FROM live l WHERE a.run_id = l.run_id AND a.step = l.step AND a.status = 'ACTIVE'
                                    RETURNING a.run_id, a.step, a.compensating, a.status
                                ), published AS (
                                    UPDATE durque.steps s SET error = NULL, hedge_at = NULL,
                                        status = CASE WHEN f.compensating THEN 'COMPENSATED' ELSE 'SUCCEEDED' END,
                                        output = CASE WHEN f.compensating THEN s.output ELSE ? END,
                                        route = CASE WHEN f.compensating THEN s.route ELSE ? END
                                    FROM finished f WHERE f.status = 'SUCCEEDED' AND s.run_id = f.run_id AND s.name = f.step
                                    RETURNING s.run_id, s.name, s.status, s.attempt, s.route
                                )
                                SELECT name, status, attempt, route FROM published
                                UNION ALL
                                SELECT s.name, s.status, s.attempt, s.route FROM durque.steps s
                                JOIN published p ON p.run_id = s.run_id AND p.name <> s.name
                                """,
                        Runs::states,
                        lease.fence(),
                        result.output(),
                        result.route());
        if (states.isEmpty()) {
            return false;
        }
        apply(c, result.effect());
        Transitions.advance(
                c, workflow, lease, states.get(lease.step()).status().name(), null, states);
        return true;
    }

    // RETURNING still sees the old attempt in the table. Only another fence keeps the round open.
    private static final String SIBLING =
            """
            RETURNING EXISTS (SELECT FROM durque.attempts b WHERE b.run_id = a.run_id
                AND b.step = a.step AND b.status = 'ACTIVE' AND b.fence <> a.fence)
            """;

    static boolean fail(Connection c, Workflow workflow, Lease lease, Throwable failure)
            throws SQLException {
        if (!lock(c, workflow, lease)) {
            return false;
        }
        String detail = failure.toString().replace((char) 0, ' ');
        if (detail.length() > 2048) {
            detail = detail.substring(0, 2048);
        }
        var sibling =
                Db.one(
                        c,
                        FENCED
                                + """
                                UPDATE durque.attempts a SET status = 'FAILED', error = ?, finished_at = clock_timestamp()
                                FROM live l WHERE a.fence = l.fence
                                """
                                + SIBLING,
                        row -> row.getBoolean(1),
                        lease.fence(),
                        detail);
        if (sibling.isEmpty()) {
            return false;
        }
        Transitions.unsuccessful(c, workflow, lease, "FAILED", detail, sibling.get());
        return true;
    }

    static int reconcile(Connection c, Catalog catalog, int limit) throws SQLException {
        // The stable timestamp is an index bound only. The conditional UPDATE below arbitrates a
        // concurrent heartbeat; a task already revoked by another transition is never resurrected.
        var candidates =
                Db.list(
                        c,
                        """
                        SELECT a.run_id, r.workflow, r.version, a.step, a.attempt, a.fence, a.worker,
                               a.speculative, a.compensating, a.expires_at
                        FROM durque.attempts a JOIN durque.runs r ON r.id = a.run_id
                        WHERE a.status = 'ACTIVE' AND a.expires_at <= statement_timestamp()
                            AND r.fingerprint = ANY (?::text[])
                        ORDER BY a.expires_at, a.fence LIMIT ? FOR NO KEY UPDATE OF r, a SKIP LOCKED
                        """,
                        row ->
                                new Lease(
                                        row.getObject(1, java.util.UUID.class),
                                        row.getString(2),
                                        row.getInt(3),
                                        row.getString(4),
                                        row.getInt(5),
                                        row.getLong(6),
                                        row.getString(7),
                                        row.getBoolean(8),
                                        row.getBoolean(9),
                                        Db.instant(row, "expires_at")),
                        catalog.fingerprints(),
                        limit);
        int reclaimed = 0;
        for (var lease : candidates) {
            var sibling =
                    Db.one(
                            c,
                            """
                            UPDATE durque.attempts a SET status = 'EXPIRED', finished_at = clock_timestamp()
                            WHERE fence = ? AND status = 'ACTIVE' AND expires_at <= clock_timestamp()
                            """
                                    + SIBLING,
                            row -> row.getBoolean(1),
                            lease.fence());
            if (sibling.isPresent()) {
                var workflow = catalog.require(lease.workflow(), lease.version());
                Transitions.unsuccessful(
                        c, workflow, lease, "EXPIRED", "Lease expired", sibling.get());
                reclaimed++;
            }
        }
        return reclaimed;
    }
}
