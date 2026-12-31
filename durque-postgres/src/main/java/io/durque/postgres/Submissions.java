package io.durque.postgres;

import io.durque.IdempotencyConflictException;
import io.durque.RunStatus;
import io.durque.Submission;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

/** Creation, replay and forks share one tenant-scoped idempotency namespace. */
final class Submissions {
    private Submissions() {}

    // A missing pin or a lost key race makes created empty and gates every other write.
    private static final String CREATE =
            """
            WITH created AS (
                INSERT INTO durque.runs
                    (tenant, workflow, version, fingerprint, request_key, input, status,
                     parent_id, parent_revision, traceparent, revision)
                SELECT ?, workflow, version, fingerprint, ?, ?, ?, ?::uuid, ?::bigint, ?, 1
                FROM durque.definitions
                WHERE workflow = ? AND version = ? AND fingerprint = ?
                  AND (NOT ? OR current_setting('transaction_isolation') = 'read committed')
                ON CONFLICT (tenant, request_key) DO NOTHING
                RETURNING id, tenant, status, revision, updated_at, parent_id, parent_revision
            ), registered AS (
                INSERT INTO durque.tenants (name)
                SELECT tenant FROM created r WHERE NOT EXISTS (
                    SELECT FROM durque.tenants t WHERE t.name = r.tenant)
                ON CONFLICT DO NOTHING
            ), specs AS (
                SELECT r.id, r.parent_id, r.parent_revision, s.*
                FROM created r CROSS JOIN unnest(
                    ?::text[], ?::bigint[], ?::integer[], ?::text[], ?::bigint[]
                ) AS s(name, delay_ms, cost, bucket, speculate_ms)
            ),
            """;

    // Sibling writes share one snapshot. Capture the actual inserted rows via RETURNING.
    private static final String HISTORY =
            """
                RETURNING run_id, name, status, attempt, output, route, checkpoint, error, due_at
            ), recorded AS (
                INSERT INTO durque.step_history
                    (run_id, name, revision, status, attempt, output, route, checkpoint, error, due_at)
                SELECT run_id, name, 1, status, attempt, output, route, checkpoint, error, due_at
                FROM initialized
            )
            INSERT INTO durque.history (run_id, revision, at, status, event)
            SELECT id, revision, updated_at, status,
                   CASE WHEN parent_id IS NULL THEN 'SUBMITTED' ELSE 'FORKED' END
            FROM created RETURNING run_id
            """;

    private static final String SUBMIT =
            CREATE
                    + """
                    initialized AS (
                        INSERT INTO durque.steps
                            (run_id, name, status, due_at, cost, bucket, speculate_ms)
                        SELECT id, name, CASE WHEN delay_ms IS NULL THEN 'WAITING' ELSE 'READY' END,
                               clock_timestamp() + delay_ms * interval '1 millisecond',
                               cost, bucket, speculate_ms
                        FROM specs
                    """
                    + HISTORY;

    // Inherit only state at the selected revision, never leases, attempts or compensation rights.
    private static final String FORK =
            CREATE
                    + """
                    receipts AS (
                        INSERT INTO durque.checkpoints (run_id, step, compensating, token_hash, revision)
                        SELECT r.id, p.step, false, p.token_hash, r.revision
                        FROM created r JOIN durque.checkpoints p ON p.run_id = r.parent_id
                        WHERE p.revision <= r.parent_revision AND NOT p.compensating
                    ), initialized AS (
                        INSERT INTO durque.steps
                            (run_id, name, status, due_at, cost, bucket, speculate_ms, output, route, checkpoint)
                        SELECT s.id, s.name, CASE WHEN p.status = 'RUNNING' THEN 'READY' ELSE p.status END,
                               CASE WHEN p.status = 'RUNNING' THEN clock_timestamp() ELSE p.due_at END,
                               s.cost, s.bucket, s.speculate_ms, p.output, p.route, p.checkpoint
                        FROM specs s CROSS JOIN LATERAL (
                            SELECT status, due_at, output, route, checkpoint FROM durque.step_history
                            WHERE run_id = s.parent_id AND name = s.name AND revision <= s.parent_revision
                            ORDER BY revision DESC LIMIT 1
                        ) p
                    """
                    + HISTORY;

    static UUID standalone(Connection c, Catalog catalog, Submission request) throws SQLException {
        // Keep the normal path to one round trip. Don't run ON CONFLICT in a stricter
        // snapshot: a waiting replay could see a serialization error instead of the winner.
        if (!c.getAutoCommit()) {
            return Db.tx(c, tx -> enlisted(tx, catalog, request));
        }
        UUID id = submitPinned(c, catalog, request, null);
        return id != null ? id : Db.tx(c, tx -> resolve(tx, catalog, request, null));
    }

    static UUID enlisted(Connection c, Catalog catalog, Submission request) throws SQLException {
        return create(c, catalog, request, null);
    }

    private record Parent(UUID id, long revision, RunStatus status) {}

    static UUID fork(
            Connection c, Catalog catalog, UUID id, long revision, String key, String tenant)
            throws SQLException {
        // Authorize the header here. FORK copies only the selected step revisions inside
        // PostgreSQL; don't materialize every output and checkpoint in the calling JVM.
        return Runs.header(
                c,
                id,
                revision,
                tenant,
                row -> {
                    var status = RunStatus.valueOf(row.getString("status"));
                    if (status != RunStatus.RUNNING && status != RunStatus.SUCCEEDED) {
                        throw new IllegalArgumentException(
                                "Fork a revision before failure or compensation");
                    }
                    var request =
                            new Submission(
                                    row.getString("tenant"),
                                    row.getString("workflow"),
                                    row.getInt("version"),
                                    key,
                                    row.getString("input"));
                    return create(c, catalog, request, new Parent(id, revision, status));
                });
    }

    private static UUID create(Connection c, Catalog catalog, Submission request, Parent parent)
            throws SQLException {
        UUID id = submitPinned(c, catalog, request, parent);
        return id != null ? id : resolve(c, catalog, request, parent);
    }

    private static UUID resolve(Connection c, Catalog catalog, Submission request, Parent parent)
            throws SQLException {
        // A fresh READ COMMITTED snapshot sees any winner we waited for. A replay needs
        // neither the original code nor a pin for the deployment's current version.
        var duplicate = existing(c, request, parent);
        if (duplicate.isPresent()) {
            return duplicate.get();
        }
        Workflow workflow = catalog.require(request.workflow(), request.version());
        boolean published =
                Db.update(
                                c,
                                """
                                INSERT INTO durque.definitions (workflow, version, fingerprint)
                                VALUES (?, ?, ?) ON CONFLICT DO NOTHING
                                """,
                                workflow.name(),
                                workflow.version(),
                                workflow.fingerprint())
                        == 1;
        UUID id = submitPinned(c, catalog, request, parent);
        if (id != null) {
            return id;
        }
        if (published) {
            // Another version won the key while we were publishing our provisional pin.
            Db.update(
                    c,
                    "DELETE FROM durque.definitions WHERE workflow = ? AND version = ?",
                    workflow.name(),
                    workflow.version());
        }
        return existing(c, request, parent)
                .orElseThrow(() ->
                        new IllegalArgumentException(
                                "Workflow "
                                        + workflow.name()
                                        + " v"
                                        + workflow.version()
                                        + " has changed. Publish changes under a new version."));
    }

    private static UUID submitPinned(
            Connection c, Catalog catalog, Submission request, Parent parent) throws SQLException {
        var definition = catalog.definition(request.workflow(), request.version());
        if (definition == null) {
            return null;
        }
        var workflow = definition.workflow;
        return Db.query(
                c,
                parent == null ? SUBMIT : FORK,
                row -> row.next() ? row.getObject(1, UUID.class) : null,
                request.tenant(),
                request.key(),
                request.input(),
                parent == null ? RunStatus.RUNNING : parent.status(),
                parent == null ? null : parent.id(),
                parent == null ? null : parent.revision(),
                TraceParent.capture(),
                workflow.name(),
                workflow.version(),
                workflow.fingerprint(),
                c.getAutoCommit(),
                definition.names,
                definition.initialDelayMs,
                definition.costs,
                definition.buckets,
                definition.speculateMs);
    }

    private static Optional<UUID> existing(Connection c, Submission request, Parent parent)
            throws SQLException {
        return Db.one(
                c,
                """
                SELECT id, workflow = ? AND version = coalesce(nullif(?, 0), version) AND input = ?
                    AND parent_id IS NOT DISTINCT FROM ?::uuid
                    AND parent_revision IS NOT DISTINCT FROM ?::bigint AS matches
                FROM durque.runs WHERE tenant = ? AND request_key = ?
                """,
                row -> {
                    if (!row.getBoolean("matches")) {
                        throw new IdempotencyConflictException(
                                "This tenant's key already identifies a different request");
                    }
                    return row.getObject("id", UUID.class);
                },
                request.workflow(),
                request.version(),
                request.input(),
                parent == null ? null : parent.id(),
                parent == null ? null : parent.revision(),
                request.tenant(),
                request.key());
    }
}
