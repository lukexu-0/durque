package io.durque.postgres;

import io.durque.Planner;
import io.durque.RunStatus;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;

/** Makes retry and cancellation decisions under the run lock. No user code runs here. */
final class Transitions {
    private Transitions() {}

    static void unsuccessful(
            Connection c,
            Workflow workflow,
            Lease lease,
            String event,
            String detail,
            boolean sibling)
            throws SQLException {
        // A hedge and its primary share one retry budget. Only the last failure closes the round.
        if (!sibling) {
            var step = workflow.step(lease.step());
            boolean retry = lease.attempt() < step.maxAttempts();
            StepStatus status =
                    lease.compensating()
                            ? (retry
                                    ? StepStatus.COMPENSATION_READY
                                    : StepStatus.COMPENSATION_FAILED)
                            : (retry ? StepStatus.READY : StepStatus.FAILED);
            Db.update(
                    c,
                    """
                    UPDATE durque.steps SET status = ?, error = ?, hedge_at = NULL,
                        due_at = CASE WHEN ? THEN clock_timestamp() + ? * interval '1 millisecond' END
                    WHERE run_id = ? AND name = ?
                    """,
                    status,
                    detail,
                    retry,
                    retry ? step.backoff(lease.attempt()).toMillis() : 0L,
                    lease.runId(),
                    lease.step());
            if (!retry) {
                var states =
                        Db.query(
                                c,
                                "SELECT name, status, attempt, route FROM durque.steps WHERE run_id = ?",
                                Runs::states,
                                lease.runId());
                advance(c, workflow, lease, event, detail, states);
                return;
            }
        }
        Runs.record(c, lease.runId(), event, lease.step(), detail);
    }

    static void advance(
            Connection c,
            Workflow workflow,
            Lease lease,
            String event,
            String detail,
            Map<String, StepView> states)
            throws SQLException {
        var status = lease.compensating() ? RunStatus.COMPENSATING : RunStatus.RUNNING;
        var plan = Planner.advance(workflow, status, states);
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
        Runs.record(c, workflow, lease, event, detail, plan);
    }
}
