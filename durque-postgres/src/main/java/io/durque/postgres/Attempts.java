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

    private static LostLeaseException lost(Lease lease) {
        return new LostLeaseException("Lease no longer active: " + lease.fence());
    }
}
