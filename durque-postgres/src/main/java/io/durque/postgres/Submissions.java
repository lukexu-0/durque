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
