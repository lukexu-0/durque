package io.durque.postgres;

import io.durque.IdempotencyConflictException;
import io.durque.RunStatus;
import io.durque.RunView;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

/** Creation, replay and forks share one tenant-scoped idempotency namespace. */
final class Submissions {
    private Submissions() {}

    static UUID fork(Connection c, Catalog catalog, UUID id, long revision, String key)
            throws SQLException {
        return fork(c, catalog, Runs.at(c, id, revision), key);
    }

    static UUID fork(Connection c, Catalog catalog, RunView source, String key)
            throws SQLException {
        if (source.status() != RunStatus.RUNNING && source.status() != RunStatus.SUCCEEDED) {
            throw new IllegalArgumentException("Fork a revision before failure or compensation");
        }
        var request =
                new Submission(
                        source.tenant(), source.workflow(), source.version(), key, source.input());
        return create(c, catalog, request, source);
    }

    static UUID create(Connection c, Catalog catalog, Submission request, RunView parent)
            throws SQLException {
        var candidate = catalog.find(request.workflow(), request.version());
        UUID id = candidate == null ? null : submitPinned(c, candidate, request, parent);
        if (id != null) {
            return id;
        }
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
        id = submitPinned(c, workflow, request, parent);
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
            Connection c, Workflow workflow, Submission request, RunView parent)
            throws SQLException {
        UUID id =
                Db.query(
                        c,
                        """
                        WITH created AS (
                            INSERT INTO durque.runs
                                (tenant, workflow, version, fingerprint, request_key, input, status,
                                 parent_id, parent_revision, traceparent)
                            SELECT ?, workflow, version, fingerprint, ?, ?, ?, ?::uuid, ?::bigint, ?
                            FROM durque.definitions
                            WHERE workflow = ? AND version = ? AND fingerprint = ?
                            ON CONFLICT (tenant, request_key) DO NOTHING RETURNING id, tenant
                        ), registered AS (
                            INSERT INTO durque.tenants (name) SELECT tenant FROM created
                            ON CONFLICT DO NOTHING
                        )
                        SELECT id FROM created
                        """,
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
                        workflow.fingerprint());
        if (id == null) {
            return null;
        }
        initialize(c, id, workflow, parent);
        if (parent != null) {
            Db.update(
                    c,
                    """
                    INSERT INTO durque.checkpoints (run_id, step, compensating, token_hash, revision)
                    SELECT ?, step, false, token_hash, 1 FROM durque.checkpoints
                    WHERE run_id = ? AND revision <= ? AND NOT compensating
                    """,
                    id,
                    parent.id(),
                    parent.revision());
        }
        Runs.record(c, id, parent == null ? "SUBMITTED" : "FORKED", null, null);
        return id;
    }

    private static Optional<UUID> existing(Connection c, Submission request, RunView parent)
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

    private static void initialize(Connection c, UUID id, Workflow workflow, RunView source)
            throws SQLException {
        try (var insert =
                c.prepareStatement(
                        """
                        INSERT INTO durque.steps
                            (run_id, name, status, output, route, checkpoint, due_at, cost, bucket, speculate_ms)
                        VALUES (?, ?, ?, ?, ?, ?, CASE WHEN ? THEN coalesce(?::timestamptz,
                            clock_timestamp() + ? * interval '1 millisecond') END, ?, ?, ?::bigint)
                        """)) {
            for (var step : workflow.steps().values()) {
                var prior = source == null ? null : source.steps().get(step.name());
                // A fork never takes over a parent's lease, attempt budget, or compensation rights.
                StepStatus status =
                        prior == null
                                ? (step.dependencies().isEmpty()
                                        ? StepStatus.READY
                                        : StepStatus.WAITING)
                                : (prior.status() == StepStatus.RUNNING
                                        ? StepStatus.READY
                                        : prior.status());
                Db.bind(
                        insert,
                        id,
                        step.name(),
                        status,
                        prior == null ? null : prior.output(),
                        prior == null ? null : prior.route(),
                        prior == null ? null : prior.checkpoint(),
                        status == StepStatus.READY,
                        prior == null ? null : prior.dueAt(),
                        prior == null ? step.delay().toMillis() : 0L,
                        step.cost(),
                        step.bucket(),
                        step.speculateAfter() == null ? null : step.speculateAfter().toMillis());
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }
}
