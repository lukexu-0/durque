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

    private static final String INPUT =
            """
            r.tenant, r.input, s.checkpoint, s.output FROM durque.attempts a
            JOIN durque.runs r ON r.id = a.run_id
            JOIN durque.steps s ON s.run_id = a.run_id AND s.name = a.step
            """
                    + OWNER
                    + " AND a.expires_at > clock_timestamp()";

    // Check authority once. Separate rows avoid both repeating the input for every parent and
    // combining potentially large outputs into a single PostgreSQL value.
    private static final String WITH_PARENTS =
            "WITH owned AS MATERIALIZED (SELECT a.run_id, "
                    + INPUT
                    + """
                    )
                    SELECT tenant, input, checkpoint, output, NULL::text AS parent FROM owned
                    UNION ALL
                    SELECT NULL, NULL, NULL, p.output, p.name FROM owned o
                    JOIN durque.steps p ON p.run_id = o.run_id
                    WHERE p.name = ANY (?::text[]) AND p.output IS NOT NULL
                    """;

    static StepContext context(Connection c, Workflow workflow, Lease lease, Checkpointer save)
            throws SQLException {
        var step = workflow.steps().get(lease.step());
        if (step == null) {
            throw lost(lease);
        }
        var parents = step.dependencies();
        try (var query = c.prepareStatement(parents.isEmpty() ? "SELECT " + INPUT : WITH_PARENTS)) {
            var args = identity(lease, workflow);
            Db.bind(query, args);
            if (!parents.isEmpty()) {
                query.setObject(args.length + 1, parents.toArray(String[]::new));
            }
            try (var rows = query.executeQuery()) {
                return context(rows, lease, save, parents.size());
            }
        }
    }

    private static StepContext context(ResultSet rows, Lease lease, Checkpointer save, int parents)
            throws SQLException {
        int capacity = parents + (lease.compensating() ? 1 : 0);
        Map<String, String> outputs = capacity > 1 ? HashMap.newHashMap(capacity) : Map.of();
        String tenant = null;
        String input = null;
        String checkpoint = null;
        while (rows.next()) {
            // Only the subject has a tenant. UNION ALL need not return it first.
            String owner = rows.getString(1);
            if (owner != null) {
                tenant = owner;
                input = rows.getString(2);
                checkpoint = rows.getString(3);
                if (!lease.compensating()) {
                    continue;
                }
            }
            String name = owner == null ? rows.getString(5) : lease.step();
            String output = rows.getString(4);
            if (capacity == 1) {
                outputs = Map.of(name, output);
            } else {
                outputs.put(name, output);
            }
        }
        if (tenant == null) {
            throw lost(lease);
        }
        return new StepContext(
                lease.runId(),
                tenant,
                input,
                lease.step(),
                lease.attempt(),
                lease.fence(),
                lease.compensating(),
                outputs,
                checkpoint,
                save);
    }

    private static LostLeaseException lost(Lease lease) {
        return new LostLeaseException("Lease no longer active: " + lease.fence());
    }

    // Match the immutable fence identity here. Lock the run in its own statement so the next
    // snapshot sees every hedge admitted while we waited, including a newly inserted sibling.
    private static boolean lock(Connection c, Workflow workflow, Lease lease) throws SQLException {
        return Db.query(
                c,
                "SELECT FROM durque.runs r JOIN durque.attempts a ON a.run_id = r.id "
                        + OWNER
                        + " FOR NO KEY UPDATE OF r",
                ResultSet::next,
                identity(lease, workflow));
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

    // With only one forward owner there is no sibling to discover in a second
    // snapshot. Lock run, then attempt, then check the clock after both waits.
    private static final String EXCLUSIVE =
            """
            WITH owned AS MATERIALIZED (
                SELECT a.fence, r.revision FROM durque.runs r JOIN durque.attempts a ON a.run_id = r.id
            """
                    + OWNER
                    + """
                        AND current_setting('transaction_isolation') = 'read committed'
                        FOR NO KEY UPDATE OF r
                    ), locked AS MATERIALIZED (
                        SELECT a.fence, a.expires_at, a.run_id, a.step, o.revision
                        FROM owned o JOIN durque.attempts a USING (fence)
                        WHERE a.status = 'ACTIVE' FOR UPDATE OF a
                    )
                    """;

    // A token receipt, progress and both history rows must either all commit or all
    // disappear. A duplicate is still a live acknowledgement, not a lost lease.
    private static final String SAVE =
            EXCLUSIVE
                    + """
                    , live AS MATERIALIZED (
                        SELECT *, ?::text AS token FROM locked WHERE expires_at > clock_timestamp()
                    ), receipt AS (
                        INSERT INTO durque.checkpoints (run_id, step, compensating, token_hash, revision)
                        SELECT run_id, step, false, sha256(convert_to(token, 'UTF8')), revision + 1
                        FROM live ON CONFLICT DO NOTHING RETURNING run_id, step
                    ), delta AS (
                        UPDATE durque.steps s SET checkpoint = l.token
                        FROM receipt t JOIN live l USING (run_id, step)
                        WHERE s.run_id = t.run_id AND s.name = t.step RETURNING s.*
                    ), bumped AS (
                        UPDATE durque.runs r SET revision = revision + 1, updated_at = clock_timestamp()
                        FROM receipt t WHERE r.id = t.run_id
                        RETURNING r.id, r.revision, r.updated_at, r.status, t.step
                    ), header AS (
                        INSERT INTO durque.history (run_id, revision, at, status, event, step)
                        SELECT id, revision, updated_at, status, 'CHECKPOINT', step FROM bumped
                        RETURNING run_id, revision
                    ), saved AS (
                    """
                    + Runs.SAVE_DELTA
                    + """
                    )
                    SELECT EXISTS (SELECT FROM live)
                    """;

    static void checkpoint(
            Connection c,
            Catalog.Definition definition,
            Lease lease,
            String progress,
            SqlEffect effect)
            throws SQLException {
        var workflow = definition.workflow;
        if (definition.chain != null
                && !lease.compensating()
                && effect == SqlEffect.NONE
                && c.getAutoCommit()) {
            try (var query = c.prepareStatement(SAVE)) {
                var owner = identity(lease, workflow);
                Db.bind(query, owner);
                query.setString(owner.length + 1, progress);
                try (var rows = query.executeQuery()) {
                    rows.next();
                    if (rows.getBoolean(1)) {
                        return;
                    }
                }
            }
            if (c.getTransactionIsolation() == Connection.TRANSACTION_READ_COMMITTED) {
                throw lost(lease);
            }
        }
        Db.tx(
                c,
                tx -> {
                    checkpointEffect(tx, workflow, lease, progress, effect);
                    return null;
                });
    }

    private static void checkpointEffect(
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

    // Sibling CTEs share a snapshot. Read the subject from RETURNING, never from the table.
    private static final String SNAPSHOT =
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
                    """;

    // Only unconditional chains can release a successor without consulting the planner.
    private static final String CHAIN =
            EXCLUSIVE
                    + """
                    , finished AS (
                        UPDATE durque.attempts a SET finished_at = clock_timestamp(), status = 'SUCCEEDED'
                        FROM locked l WHERE a.fence = l.fence AND l.expires_at > clock_timestamp()
                        RETURNING a.run_id, a.step
                    ), transition AS (
                        SELECT f.*, ?::text AS successor FROM finished f
                    ), published AS (
                        UPDATE durque.steps s SET status = 'SUCCEEDED', output = ?, route = ?, error = NULL
                        FROM finished f WHERE s.run_id = f.run_id AND s.name = f.step
                        RETURNING s.*
                    ), released AS (
                        UPDATE durque.steps s SET status = 'READY',
                            due_at = clock_timestamp() + ? * interval '1 millisecond'
                        FROM transition t WHERE s.run_id = t.run_id AND s.name = t.successor
                        RETURNING s.*
                    ), delta AS (
                        TABLE published UNION ALL TABLE released
                    ), bumped AS (
                        UPDATE durque.runs r SET revision = revision + 1, updated_at = clock_timestamp(),
                            status = CASE WHEN t.successor IS NULL THEN 'SUCCEEDED' ELSE 'RUNNING' END
                        FROM transition t WHERE r.id = t.run_id
                        RETURNING r.id, r.revision, r.updated_at, r.status, t.step
                    ), header AS (
                        INSERT INTO durque.history (run_id, revision, at, status, event, step)
                        SELECT id, revision, updated_at, status, 'SUCCEEDED', step FROM bumped
                        RETURNING run_id, revision
                    )
                    """
                    + Runs.SAVE_DELTA;

    static boolean complete(
            Connection c, Catalog.Definition definition, Lease lease, StepResult result)
            throws SQLException {
        var workflow = definition.workflow;
        if (definition.chain != null
                && !lease.compensating()
                && result.effect() == SqlEffect.NONE
                && c.getAutoCommit()) {
            var successor = definition.chain.get(lease.step());
            try (var query = c.prepareStatement(CHAIN)) {
                var owner = identity(lease, workflow);
                Db.bind(query, owner);
                query.setString(owner.length + 1, successor == null ? null : successor.name());
                query.setString(owner.length + 2, result.output());
                query.setString(owner.length + 3, result.route());
                query.setLong(
                        owner.length + 4, successor == null ? 0 : successor.delay().toMillis());
                if (query.executeUpdate() != 0) {
                    return true;
                }
                // No writes: distinguish a lost fence from a pool requiring an explicit
                // READ COMMITTED transaction. Don't probe isolation for every success.
                if (c.getTransactionIsolation() == Connection.TRANSACTION_READ_COMMITTED) {
                    return false;
                }
            }
        }
        return Db.tx(c, tx -> advance(tx, workflow, lease, result));
    }

    private static boolean advance(Connection c, Workflow workflow, Lease lease, StepResult result)
            throws SQLException {
        if (!lock(c, workflow, lease)) {
            return false;
        }
        var states =
                Db.query(c, SNAPSHOT, Runs::states, lease.fence(), result.output(), result.route());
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
