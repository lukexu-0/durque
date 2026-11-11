package io.durque.postgres;

import io.durque.Checkpointer;
import io.durque.EffectException;
import io.durque.LostLeaseException;
import io.durque.SqlEffect;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Objects;

/**
 * Only this boundary authorizes business writes. A run lock serializes forks of the execution path.
 */
final class Attempts {
    private Attempts() {}

    private static final String LIVE =
            """
            FROM durque.attempts a
            JOIN durque.runs r ON r.id = a.run_id
            JOIN durque.steps s ON s.run_id = a.run_id AND s.name = a.step
            WHERE a.fence = ? AND a.run_id = ? AND a.step = ? AND a.worker = ? AND a.attempt = ?
              AND a.speculative = ? AND a.compensating = ? AND r.fingerprint = ?
              AND a.status = 'ACTIVE' AND a.expires_at > clock_timestamp()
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
            workflow.fingerprint()
        };
    }

    static StepContext context(Connection c, Workflow workflow, Lease lease, Checkpointer save)
            throws SQLException {
        var step = workflow.step(lease.step());
        return Db.one(
                        c,
                        "SELECT r.tenant, r.input, s.checkpoint, s.output " + LIVE,
                        row -> {
                            var outputs = new HashMap<String, String>();
                            if (!step.dependencies().isEmpty()) {
                                try (var query =
                                        c.prepareStatement(
                                                """
                                                SELECT name, output FROM durque.steps
                                                WHERE run_id = ? AND name = ANY (?::text[]) AND output IS NOT NULL
                                                """)) {
                                    Db.bind(
                                            query,
                                            lease.runId(),
                                            step.dependencies().toArray(String[]::new));
                                    try (var parents = query.executeQuery()) {
                                        while (parents.next()) {
                                            outputs.put(parents.getString(1), parents.getString(2));
                                        }
                                    }
                                }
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
                        },
                        identity(lease, workflow))
                .orElseThrow(() -> lost(lease));
    }

    private static LostLeaseException lost(Lease lease) {
        return new LostLeaseException("Lease no longer active: " + lease.fence());
    }

    private static boolean lock(Connection c, Workflow workflow, Lease lease) throws SQLException {
        // Lock the run first. A pure attempt lock wait need not recheck LIVE, so test the
        // deadline again outside the materialized row lock before authorizing any effect.
        return Db.one(
                                c,
                                "SELECT id FROM durque.runs WHERE id = ? FOR NO KEY UPDATE",
                                row -> true,
                                lease.runId())
                        .isPresent()
                && Db.one(
                                c,
                                "WITH locked AS MATERIALIZED (SELECT a.expires_at "
                                        + LIVE
                                        + """
                                        FOR UPDATE OF a)
                                        SELECT 1 FROM locked WHERE expires_at > clock_timestamp()
                                        """,
                                row -> true,
                                identity(lease, workflow))
                        .isPresent();
    }

    static void checkpoint(
            Connection c, Workflow workflow, Lease lease, String progress, SqlEffect effect)
            throws SQLException {
        Objects.requireNonNull(progress, "progress");
        if (!lock(c, workflow, lease)) {
            throw lost(lease);
        }
        if (!lease.compensating() && workflow.step(lease.step()).speculateAfter() != null) {
            throw new IllegalStateException(
                    "Intermediate writes require an exclusive, non-speculative step");
        }
        int first =
                Db.update(
                        c,
                        """
                        INSERT INTO durque.checkpoints (run_id, step, compensating, token_hash, revision)
                        SELECT id, ?, ?, sha256(convert_to(?::text, 'UTF8')), revision + 1
                        FROM durque.runs WHERE id = ? ON CONFLICT DO NOTHING
                        """,
                        lease.step(),
                        lease.compensating(),
                        progress,
                        lease.runId());
        if (first != 0) {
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
        try {
            effect.apply(c);
        } catch (SQLException | RuntimeException e) {
            throw new EffectException(e);
        }
    }

    static boolean complete(Connection c, Workflow workflow, Lease lease, StepResult result)
            throws SQLException {
        if (!lock(c, workflow, lease)) {
            return false;
        }
        Db.update(
                c,
                """
                UPDATE durque.attempts SET status = CASE WHEN fence = ? THEN 'SUCCEEDED' ELSE 'REVOKED' END,
                    finished_at = clock_timestamp() WHERE run_id = ? AND step = ? AND status = 'ACTIVE'
                """,
                lease.fence(),
                lease.runId(),
                lease.step());
        apply(c, result.effect());
        if (lease.compensating()) {
            Db.update(
                    c,
                    """
                    UPDATE durque.steps SET status = 'COMPENSATED', error = NULL
                    WHERE run_id = ? AND name = ?
                    """,
                    lease.runId(),
                    lease.step());
        } else {
            Db.update(
                    c,
                    """
                    UPDATE durque.steps SET status = 'SUCCEEDED', output = ?, route = ?, error = NULL, hedge_at = NULL
                    WHERE run_id = ? AND name = ?
                    """,
                    result.output(),
                    result.route(),
                    lease.runId(),
                    lease.step());
        }
        Transitions.advance(
                c, workflow, lease, lease.compensating() ? "COMPENSATED" : "SUCCEEDED", null);
        return true;
    }

    static boolean fail(Connection c, Workflow workflow, Lease lease, Throwable failure)
            throws SQLException {
        if (!lock(c, workflow, lease)) {
            return false;
        }
        String detail = failure.toString().replace((char) 0, ' ');
        if (detail.length() > 2048) {
            detail = detail.substring(0, 2048);
        }
        Db.update(
                c,
                """
                UPDATE durque.attempts SET status = 'FAILED', error = ?, finished_at = clock_timestamp()
                WHERE fence = ?
                """,
                detail,
                lease.fence());
        Transitions.unsuccessful(c, workflow, lease, "FAILED", detail);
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
                        ORDER BY a.expires_at, a.fence LIMIT ? FOR NO KEY UPDATE OF r SKIP LOCKED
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
                                        Db.instant(row, "expires_at"),
                                        null),
                        catalog.fingerprints(),
                        limit);
        int reclaimed = 0;
        for (var lease : candidates) {
            if (Db.update(
                            c,
                            """
                            UPDATE durque.attempts SET status = 'EXPIRED', finished_at = clock_timestamp()
                            WHERE fence = ? AND status = 'ACTIVE' AND expires_at <= clock_timestamp()
                            """,
                            lease.fence())
                    == 1) {
                var workflow = catalog.require(lease.workflow(), lease.version());
                Transitions.unsuccessful(c, workflow, lease, "EXPIRED", "Lease expired");
                reclaimed++;
            }
        }
        return reclaimed;
    }
}
