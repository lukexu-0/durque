package io.durque.postgres;

import io.durque.IdempotencyConflictException;
import io.durque.RunStatus;
import io.durque.RunView;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Creation, replay and forks share one tenant-scoped idempotency namespace. */
final class Submissions {
    private Submissions() {}

    static UUID fork(Connection c, Catalog catalog, UUID id, long revision, String key)
            throws SQLException {
        RunView source = Runs.at(c, id, revision);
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
        // Resolve a duplicate *before* looking up the latest code; the original version may be
        // retired.
        var duplicate = existing(c, request, parent);
        if (duplicate.isPresent()) {
            return duplicate.get();
        }
        Workflow workflow = catalog.require(request.workflow(), request.version());
        boolean firstVersion = Catalog.pin(c, workflow);
        Db.update(
                c,
                "INSERT INTO durque.tenants (name) VALUES (?) ON CONFLICT DO NOTHING",
                request.tenant());
        var inserted =
                Db.one(
                        c,
                        """
                        INSERT INTO durque.runs
                            (tenant, workflow, version, fingerprint, request_key, input, status,
                             parent_id, parent_revision, traceparent)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT (tenant, request_key) DO NOTHING RETURNING id
                        """,
                        row -> row.getObject(1, UUID.class),
                        request.tenant(),
                        workflow.name(),
                        workflow.version(),
                        workflow.fingerprint(),
                        request.key(),
                        request.input(),
                        parent == null ? RunStatus.RUNNING : parent.status(),
                        parent == null ? null : parent.id(),
                        parent == null ? null : parent.revision(),
                        TraceParent.capture());
        if (inserted.isEmpty()) {
            if (firstVersion) {
                Catalog.discardUnpublished(c, workflow);
            }
            // ON CONFLICT waited for the winner. A new statement sees it at READ COMMITTED.
            return existing(c, request, parent).orElseThrow();
        }
        UUID id = inserted.get();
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
                SELECT id, workflow, version, input, parent_id, parent_revision
                FROM durque.runs WHERE tenant = ? AND request_key = ?
                """,
                row -> {
                    if (!request.workflow().equals(row.getString("workflow"))
                            || (request.version() != 0
                                    && request.version() != row.getInt("version"))
                            || !request.input().equals(row.getString("input"))
                            || !Objects.equals(
                                    parent == null ? null : parent.id(),
                                    row.getObject("parent_id", UUID.class))
                            || !Objects.equals(
                                    parent == null ? null : parent.revision(),
                                    row.getObject("parent_revision", Long.class))) {
                        throw new IdempotencyConflictException(
                                "This tenant's key already identifies a different request");
                    }
                    return row.getObject("id", UUID.class);
                },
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
                            clock_timestamp() + ? * interval '1 millisecond') END, ?, ?, ?)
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
