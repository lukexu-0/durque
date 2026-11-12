package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.awaitility.core.ConditionFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.PGConnection;

class AdmissionRaceIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(1);

    @BeforeAll
    void installCommitGate() throws SQLException {
        Durque.migrate(dataSource);
        // Deferred until COMMIT: the attempt has changed, but other sessions still see the old row.
        try (var connection = dataSource.getConnection();
                var sql = connection.createStatement()) {
            sql.execute(
                    """
                    CREATE FUNCTION pause_attempt_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        PERFORM pg_advisory_xact_lock(hashtext(TG_OP || ':' || NEW.worker));
                        RETURN NULL;
                    END;
                    $$;
                    CREATE CONSTRAINT TRIGGER pause_attempt_commit
                    AFTER INSERT OR UPDATE ON durque.attempts DEFERRABLE INITIALLY DEFERRED
                    FOR EACH ROW EXECUTE FUNCTION pause_attempt_commit()
                    """);
        }
    }

    @Test
    void anUncommittedRenewalStillOccupiesTheOnlySlotAfterTheOldDeadline() throws Exception {
        var owner = engine(Workflow.builder("running", 1).step(work()).build());
        var other = engine(Workflow.builder("waiting", 1).step(work()).build());
        owner.configureTenant("limited", new TenantPolicy(1, 1));
        owner.submit(new Submission("limited", "running", 1, "a", ""));
        var queued = other.submit(new Submission("limited", "waiting", 1, "b", ""));
        var active = owner.claim("renewer", Duration.ofSeconds(1)).orElseThrow();

        // The other dispatcher cannot reconcile the apparently expired, unsupported workflow.
        var race =
                raceClaim(
                        "UPDATE:renewer",
                        () -> owner.heartbeat(active, LEASE),
                        other,
                        active.expiresAt());
        assertThat(race.leader()).isTrue();
        assertThat(race.challenger()).isEmpty();
        assertThat(other.claim("afterRenewal", LEASE)).isEmpty();
        assertThat(owner.complete(active, StepResult.complete("done"))).isTrue();
        assertThat(other.claim("next", LEASE).orElseThrow().runId()).isEqualTo(queued);
    }

    @Test
    void overlappingDispatchersSpendThreePriorityTurnsBeforeRotating() throws Exception {
        var priority = Workflow.builder("priority", 1).step(work()).build();
        var regular = Workflow.builder("regular", 1).step(work()).build();
        var first = engine(priority, regular);
        var second = engine(priority, regular);
        first.configureTenant("gold", new TenantPolicy(3, 10));
        first.configureTenant("silver", new TenantPolicy(1, 10));
        for (int i = 0; i < 4; i++) {
            first.submit(new Submission("gold", "priority", 1, "job-" + i, ""));
            first.submit(new Submission("silver", "regular", 1, "job-" + i, ""));
        }

        var order = new ArrayList<String>();
        for (int pair = 0; pair < 2; pair++) {
            var race =
                    raceClaim(
                            "INSERT:leader",
                            () -> first.claim("leader", LEASE).orElseThrow(),
                            second,
                            Instant.EPOCH);
            order.add(race.leader().workflow());
            // A dispatcher that yielded the contested turn retries after the leader commits.
            var next = race.challenger().or(() -> second.claim("retry", LEASE));
            order.add(next.orElseThrow().workflow());
        }
        assertThat(order).containsExactly("priority", "priority", "priority", "regular");
    }

    @Test
    void losingALatestSubmissionDoesNotPinTheUnusedDefinition() throws Exception {
        var v1 = engine(Workflow.builder("upgrade", 1).step(work()).build());
        var v2 = engine(Workflow.builder("upgrade", 2).step(work()).build());
        // Ensure the duplicate waits on the run key, not on creation of the tenant.
        v1.configureTenant("rollout", new TenantPolicy(1, 10));
        var request = new Submission("rollout", "upgrade", 0, "same", "");
        try (var threads = Executors.newVirtualThreadPerTaskExecutor();
                var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            var winner = v1.submit(connection, request);
            var duplicate = threads.submit(() -> v2.submit(request));
            try {
                awaitWaiter(connection, Instant.EPOCH);
            } finally {
                connection.commit();
            }
            assertThat(duplicate.get(5, SECONDS)).isEqualTo(winner);
            assertThat(v1.find(winner).orElseThrow().version()).isEqualTo(1);
        }

        var revised =
                engine(Workflow.builder("upgrade", 2).revision("revised").step(work()).build());
        var next = revised.submit(new Submission("rollout", "upgrade", 0, "new", ""));
        assertThat(revised.claim("upgraded", LEASE).orElseThrow().runId()).isEqualTo(next);
    }

    private record Race<T>(T leader, Optional<Lease> challenger) {}

    private <T> Race<T> raceClaim(String gate, Callable<T> action, Durque other, Instant notBefore)
            throws Exception {
        try (var threads = Executors.newVirtualThreadPerTaskExecutor();
                var blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            Future<T> leader;
            Future<Optional<Lease>> challenger;
            try (var lock = blocker.prepareStatement("SELECT pg_advisory_xact_lock(hashtext(?))")) {
                lock.setString(1, gate);
                lock.execute();
                leader = threads.submit(action);
                int committing = awaitWaiter(blocker, notBefore);
                challenger = threads.submit(() -> other.claim("challenger", LEASE));
                // Release only once the challenger has made its decision or is waiting for the
                // leader.
                poll().until(() ->
                        challenger.isDone() || waiter(blocker, committing, Instant.EPOCH) != null);
            } finally {
                blocker.rollback();
            }
            return new Race<>(leader.get(5, SECONDS), challenger.get(5, SECONDS));
        }
    }

    private static int awaitWaiter(Connection blocker, Instant notBefore) throws SQLException {
        int pid = blocker.unwrap(PGConnection.class).getBackendPID();
        return poll().until(() -> waiter(blocker, pid, notBefore), Objects::nonNull);
    }

    private static Integer waiter(Connection connection, int blocker, Instant notBefore)
            throws SQLException {
        try (var sql =
                connection.prepareStatement(
                        """
                        SELECT pid FROM pg_locks WHERE NOT granted AND ? = ANY(pg_blocking_pids(pid))
                          AND clock_timestamp() >= ?
                        """)) {
            sql.setInt(1, blocker);
            sql.setTimestamp(2, Timestamp.from(notBefore));
            try (var rows = sql.executeQuery()) {
                return rows.next() ? rows.getInt(1) : null;
            }
        }
    }

    private static ConditionFactory poll() {
        return await().pollDelay(Duration.ZERO)
                .pollInterval(Duration.ofMillis(10))
                .atMost(5, SECONDS);
    }

    private Durque engine(Workflow... workflows) {
        return new Durque(dataSource, List.of(workflows));
    }

    private static Step.Builder work() {
        return Step.named("work", context -> StepResult.complete(context.input()));
    }
}
