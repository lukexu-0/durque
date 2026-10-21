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
}
