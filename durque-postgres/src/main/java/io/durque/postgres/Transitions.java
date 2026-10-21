package io.durque.postgres;

import io.durque.Planner;
import io.durque.RunStatus;
import io.durque.StepStatus;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;

/** Applies a pure planner delta while the caller holds the run lock. No user code runs here. */
final class Transitions {
    private Transitions() {}

    static void advance(Connection c, Workflow workflow, Lease lease, String event, String detail)
            throws SQLException {
        var status = lease.compensating() ? RunStatus.COMPENSATING : RunStatus.RUNNING;
        var plan = Planner.advance(workflow, status, Runs.states(c, lease.runId()));
        if (plan.status() != status) {
            Db.update(
                    c,
                    "UPDATE durque.runs SET status = ? WHERE id = ?",
                    plan.status(),
                    lease.runId());
        }
        if (plan.changes().containsValue(StepStatus.CANCELLED)) {
            // Cancel forward work before admitting any compensation. Late handlers are fenced.
            Db.update(
                    c,
                    """
                    UPDATE durque.attempts SET status = 'REVOKED', finished_at = clock_timestamp()
                    WHERE run_id = ? AND status = 'ACTIVE'
                    """,
                    lease.runId());
        }
        if (!plan.changes().isEmpty()) {
            try (var update =
                    c.prepareStatement(
                            """
                            UPDATE durque.steps SET status = ?, hedge_at = NULL,
                                due_at = CASE WHEN ? THEN clock_timestamp() + ? * interval '1 millisecond' END,
                                attempt = CASE WHEN ? THEN 0 ELSE attempt END,
                                checkpoint = CASE WHEN ? THEN NULL ELSE checkpoint END
                            WHERE run_id = ? AND name = ?
                            """)) {
                for (var entry : plan.changes().entrySet()) {
                    var next = entry.getValue();
                    boolean undo = next == StepStatus.COMPENSATION_READY;
                    boolean ready = next == StepStatus.READY;
                    long delay = ready ? workflow.step(entry.getKey()).delay().toMillis() : 0;
                    Db.bind(
                            update,
                            next,
                            ready || undo,
                            delay,
                            undo,
                            undo,
                            lease.runId(),
                            entry.getKey());
                    update.addBatch();
                }
                update.executeBatch();
            }
        }
        Runs.record(c, lease.runId(), event, lease.step(), detail, plan.changes().keySet());
    }
}
