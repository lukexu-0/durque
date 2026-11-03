package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

@Execution(ExecutionMode.SAME_THREAD)
class FencingSchedulesIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(5);

    private enum Operation {
        CLAIM,
        COMMIT,
        FAIL,
        EXPIRE,
        REDELIVER
    }

    private record Event(String worker, Operation operation) {
        @Override
        public String toString() {
            return worker + ":" + operation;
        }
    }

    private record Delivery(Lease lease, StepResult result) {}

    private static boolean feasible(List<Event> events) {
        boolean committed = false;
        for (var event : events) {
            if (committed
                    && (event.operation() == Operation.CLAIM
                            || event.operation() == Operation.EXPIRE)) {
                return false;
            }
            committed |= event.operation() == Operation.COMMIT;
        }
        return true;
    }

    private static Delivery claim(
            Durque engine, UUID run, String worker, int round, boolean speculative)
            throws Exception {
        var lease = engine.claim(worker, LEASE).orElseThrow();
        assertThat(lease.runId()).isEqualTo(run);
        assertThat(lease.attempt()).isEqualTo(round);
        assertThat(lease.speculative()).isEqualTo(speculative);
        return new Delivery(lease, engine.invoke(lease));
    }

    private void makeHedgeDue(UUID run) throws SQLException {
        try (var connection = dataSource.getConnection();
                var update =
                        connection.prepareStatement(
                                """
                                UPDATE durque.steps SET hedge_at = clock_timestamp()
                                WHERE run_id = ? AND name = 'publish' AND hedge_at IS NOT NULL
                                """)) {
            update.setObject(1, run);
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private void expire(Lease lease) throws SQLException {
        try (var connection = dataSource.getConnection();
                var update =
                        connection.prepareStatement(
                                """
                                UPDATE durque.attempts SET expires_at = clock_timestamp()
                                WHERE run_id = ? AND fence = ? AND status = 'ACTIVE'
                                """)) {
            update.setObject(1, lease.runId());
            update.setLong(2, lease.fence());
            assertThat(update.executeUpdate()).isOne();
        }
    }

    private List<Long> fences(String query, UUID run) throws SQLException {
        try (var connection = dataSource.getConnection();
                var select = connection.prepareStatement(query)) {
            select.setObject(1, run);
            try (var rows = select.executeQuery()) {
                var fences = new ArrayList<Long>();
                while (rows.next()) {
                    fences.add(rows.getLong(1));
                }
                return fences;
            }
        }
    }
}
