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

    @TestFactory
    List<DynamicTest> onlyTheFirstLiveCommitCanPublish() throws SQLException {
        var workflow =
                Workflow.builder("fencing", 1)
                        .step(
                                Step.named(
                                                "publish",
                                                context ->
                                                        StepResult.complete(
                                                                        Long.toString(
                                                                                context.fence()))
                                                                .withEffect(connection -> {
                                                                    try (var insert =
                                                                            connection
                                                                                    .prepareStatement(
                                                                                            "INSERT INTO publications(run_id, fence) VALUES (?, ?)")) {
                                                                        insert.setObject(
                                                                                1, context.runId());
                                                                        insert.setLong(
                                                                                2, context.fence());
                                                                        insert.executeUpdate();
                                                                    }
                                                                }))
                                        .retry(2, Duration.ZERO)
                                        .speculateAfter(Duration.ofMinutes(1)))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        // Deliberately no uniqueness constraint: even identical duplicate writes must be visible.
        try (var connection = dataSource.getConnection();
                var statement = connection.createStatement()) {
            statement.execute(
                    "CREATE TABLE publications(run_id uuid NOT NULL, fence bigint NOT NULL)");
        }

        // Fix A's claim first by symmetry. Shuffle A's two remaining messages into B's three,
        // preserving each sender's order. A result can arrive again even after failure or expiry.
        var tests = new ArrayList<DynamicTest>();
        var outcomes = List.of(Operation.COMMIT, Operation.FAIL, Operation.EXPIRE);
        for (var a : outcomes) {
            for (var b : outcomes) {
                for (int first = 0; first < 4; first++) {
                    for (int second = first + 1; second < 5; second++) {
                        var events =
                                new ArrayList<>(
                                        List.of(
                                                new Event("B", Operation.CLAIM),
                                                new Event("B", b),
                                                new Event("B", Operation.REDELIVER)));
                        events.add(first, new Event("A", a));
                        events.add(second, new Event("A", Operation.REDELIVER));
                        if (feasible(events)) {
                            tests.add(
                                    dynamicTest(events.toString(), () -> exercise(engine, events)));
                        }
                    }
                }
            }
        }
        // 3 x 3 outcomes, 10 shuffles each, less 12 post-commit claims and 6 post-revocation
        // expiries.
        assertThat(tests).hasSize(72);
        return tests;
    }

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

    private void exercise(Durque engine, List<Event> events) throws Exception {
        var run = engine.submit(new Submission("schedules", "fencing", 1, events.toString(), ""));
        var deliveries = new LinkedHashMap<String, Delivery>();
        deliveries.put("A", claim(engine, run, "A", 1, false));
        boolean overlap = events.getFirst().operation() == Operation.CLAIM;
        Lease winner = null;
        for (var event : events) {
            var delivery = deliveries.get(event.worker());
            switch (event.operation()) {
                case CLAIM -> {
                    if (overlap) {
                        makeHedgeDue(run);
                    } else {
                        engine.reconcile(2);
                    }
                    var next = claim(engine, run, "B", overlap ? 1 : 2, overlap);
                    assertThat(next.lease().fence())
                            .isNotEqualTo(deliveries.get("A").lease().fence());
                    deliveries.put("B", next);
                }
                case EXPIRE -> {
                    expire(delivery.lease());
                    assertThat(engine.heartbeat(delivery.lease(), LEASE)).isFalse();
                }
                case FAIL ->
                        assertThat(
                                        engine.fail(
                                                delivery.lease(),
                                                new IllegalStateException("failed")))
                                .isEqualTo(winner == null);
                case COMMIT -> {
                    assertThat(engine.complete(delivery.lease(), delivery.result()))
                            .isEqualTo(winner == null);
                    if (winner == null) {
                        winner = delivery.lease();
                    }
                }
                case REDELIVER ->
                        assertThat(engine.complete(delivery.lease(), delivery.result())).isFalse();
            }
        }

        engine.reconcile(2);
        // Two failed siblings consume one round; sequential failures exhaust both rounds.
        if (winner == null && overlap) {
            var retry = claim(engine, run, "retry", 2, false);
            for (var stale : deliveries.values()) {
                assertThat(engine.complete(stale.lease(), stale.result())).isFalse();
            }
            assertThat(engine.complete(retry.lease(), retry.result())).isTrue();
            winner = retry.lease();
        }
        var view = engine.find(run).orElseThrow();
        var step = view.steps().get("publish");
        var writes = fences("SELECT fence FROM publications WHERE run_id = ?", run);
        if (winner == null) {
            assertThat(view.status()).isEqualTo(RunStatus.FAILED);
            assertThat(step.status()).isEqualTo(StepStatus.FAILED);
            assertThat(writes).isEmpty();
        } else {
            assertThat(view.status()).isEqualTo(RunStatus.SUCCEEDED);
            assertThat(step.status()).isEqualTo(StepStatus.SUCCEEDED);
            assertThat(step.output()).isEqualTo(Long.toString(winner.fence()));
            assertThat(writes).containsExactly(winner.fence());
        }
        assertThat(
                        fences(
                                "SELECT fence FROM durque.attempts WHERE run_id = ? AND status = 'ACTIVE'",
                                run))
                .isEmpty();
        assertThat(engine.claim("probe", LEASE)).isEmpty();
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
