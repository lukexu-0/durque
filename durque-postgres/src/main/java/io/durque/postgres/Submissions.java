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
}
