package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.zaxxer.hikari.HikariDataSource;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.WorkerConfig;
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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;

@Execution(ExecutionMode.SAME_THREAD)
class AdmissionRaceIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(1);

    @BeforeAll
    void installCommitGate() {
        Durque.migrate(dataSource);
        // Deferred until COMMIT: the attempt has changed, but other sessions still see the old row.
        jdbc.execute(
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

    @BeforeEach
    void resetQueuesAndPins() {
        jdbc.execute("TRUNCATE durque.tenants, durque.definitions CASCADE");
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void anUncommittedRenewalStillOccupiesItsSlotAfterTheOldDeadline(int quota) throws Exception {
        var owner = engine(Workflow.builder("running", 1).step(work()).build());
        var other = engine(Workflow.builder("waiting", 1).step(work()).build());
        owner.configureTenant("limited", new TenantPolicy(1, quota));
        var peers = new ArrayList<Callable<Boolean>>();
        for (int i = 1; i < quota; i++) {
            owner.submit(new Submission("limited", "running", 1, "peer-" + i, ""));
            var peer = owner.claim("peer-" + i, LEASE).orElseThrow();
            peers.add(() -> owner.heartbeat(peer, LEASE));
        }
        owner.submit(new Submission("limited", "running", 1, "a", ""));
        var queued = other.submit(new Submission("limited", "waiting", 1, "b", ""));
        other.submit(new Submission("limited", "waiting", 1, "overflow", ""));
        var active = owner.claim("renewer", Duration.ofSeconds(1)).orElseThrow();

        // The other dispatcher cannot reconcile the apparently expired, unsupported workflow.
        var race =
                raceClaim(
                        "UPDATE:renewer",
                        () -> owner.heartbeat(active, LEASE),
                        other,
                        active.expiresAt(),
                        peers);
        assertThat(race.leader()).isTrue();
        assertThat(race.challenger()).isEmpty();
        assertThat(other.claim("afterRenewal", LEASE)).isEmpty();
        assertThat(owner.complete(active, StepResult.complete("done"))).isTrue();
        assertThat(other.claim("next", LEASE).orElseThrow().runId()).isEqualTo(queued);
        assertThat(other.claim("overflow", LEASE)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"TRANSACTION_REPEATABLE_READ", "TRANSACTION_SERIALIZABLE"})
    void poolDefaultsCannotHideARenewalBetweenRecoveryAndAdmission(String isolation)
            throws Exception {
        var owner = engine(Workflow.builder("owner", 1).step(work()).build());
        owner.configureTenant("one", new TenantPolicy(1, 1));
        owner.submit(new Submission("one", "owner", 1, "old", ""));
        try (var pool = new HikariDataSource();
                var threads = Executors.newVirtualThreadPerTaskExecutor();
                var gate = dataSource.getConnection();
                var sql = gate.createStatement()) {
            pool.setJdbcUrl(jdbcUrl);
            pool.setUsername(username);
            pool.setPassword(password);
            pool.setTransactionIsolation(isolation);
            var other =
                    new Durque(pool, List.of(Workflow.builder("other", 1).step(work()).build()));
            var queued = other.submit(new Submission("one", "other", 1, "new", ""));
            var lease = owner.claim("live", Duration.ofSeconds(1)).orElseThrow();
            // The claim has taken a reconciliation snapshot when the queue query reaches buckets.
            gate.setAutoCommit(false);
            sql.execute("LOCK TABLE durque.buckets IN ACCESS EXCLUSIVE MODE");
            var claim = threads.submit(() -> other.claim("contender", LEASE));
            try {
                awaitWaiter(gate, Instant.EPOCH);
                assertThat(owner.heartbeat(lease, LEASE)).isTrue();
                awaitWaiter(gate, lease.expiresAt());
            } finally {
                gate.rollback();
            }
            assertThat(claim.get(5, SECONDS)).isEmpty();
            assertThat(owner.complete(lease, StepResult.complete("done"))).isTrue();
            var next = other.claim("after", LEASE).orElseThrow();
            assertThat(next.runId()).isEqualTo(queued);
            assertThat(other.complete(next, StepResult.complete("delivered"))).isTrue();
            assertThat(other.find(queued).orElseThrow().steps().get(next.step()).output())
                    .isEqualTo("delivered");
        }
    }

    @ParameterizedTest
    @CsvSource({"2, 1", "4, 2"})
    void aDelayedBatchDoesNotBlockRenewalBeyondItsTurn(int slots, int weight) throws Exception {
        var engine = engine(Workflow.builder("tasks", 1).step(work()).build());
        engine.configureTenant("first", new TenantPolicy(weight, 2));
        engine.configureTenant("second", new TenantPolicy(1, 2));
        engine.submit(new Submission("independent", "tasks", 1, "running", ""));
        var live = engine.claim("peer", LEASE).orElseThrow();
        for (var tenant : List.of("first", "second", "independent")) {
            engine.submit(new Submission(tenant, "tasks", 1, "waiting", ""));
        }
        var config = new WorkerConfig("batch", slots, slots, LEASE, Duration.ofMillis(50), LEASE);
        try (var gate = dataSource.getConnection();
                var sql = gate.createStatement();
                var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            gate.setAutoCommit(false);
            sql.execute("SELECT pg_advisory_xact_lock(hashtext('INSERT:batch'))");
            try (var _ = engine.start(config)) {
                try {
                    awaitWaiter(gate, Instant.EPOCH);
                    var renewal = threads.submit(() -> engine.heartbeat(live, LEASE));
                    assertThat(renewal.get(5, SECONDS)).isTrue();
                } finally {
                    gate.rollback();
                }
            }
        }
    }

    @Test
    void aContestedLaterTurnCannotSuppressTheFirstGrant() throws Exception {
        var engine = engine(Workflow.builder("front", 1).step(work()).build());
        var first = engine.submit(new Submission("first", "front", 1, "head", "ready"));
        var second = engine.submit(new Submission("second", "front", 1, "head", "later"));
        try (var gate = dataSource.getConnection();
                var sql = gate.createStatement()) {
            gate.setAutoCommit(false);
            sql.execute("SELECT FROM durque.tenants WHERE name = 'second' FOR UPDATE");
            try (var _ = engine.start(WorkerConfig.defaults("available"))) {
                try {
                    poll().until(() -> engine.find(first).orElseThrow().status().terminal());
                    assertThat(engine.find(first).orElseThrow().steps().get("work").output())
                            .isEqualTo("ready");
                    assertThat(engine.find(second).orElseThrow().revision()).isOne();
                } finally {
                    gate.rollback();
                }
                poll().until(() -> engine.find(second).orElseThrow().status().terminal());
            }
        }
    }

    @Test
    void aWaitingDuplicateCannotRepublishAnAlreadyAdvancedChain() throws Exception {
        var workflow =
                Workflow.builder("chain", 1)
                        .step(work())
                        .step(
                                Step.named("later", ctx -> StepResult.complete(ctx.input()))
                                        .after("work")
                                        .delay(Duration.ofHours(1)))
                        .build();
        var engine = engine(workflow);
        var id = engine.submit(new Submission("shop", "chain", 1, "request", "value"));
        var lease = engine.claim("original", LEASE).orElseThrow();
        try (var gate = dataSource.getConnection();
                var lock = gate.createStatement();
                var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            gate.setAutoCommit(false);
            lock.execute("SELECT pg_advisory_xact_lock(hashtext('UPDATE:original'))");
            var first = threads.submit(() -> engine.complete(lease, StepResult.complete("first")));
            Future<Boolean> duplicate;
            try {
                int committing = awaitWaiter(gate, Instant.EPOCH);
                duplicate =
                        threads.submit(() -> engine.complete(lease, StepResult.complete("stale")));
                poll().until(() -> waiter(gate, committing, Instant.EPOCH) != null);
            } finally {
                gate.rollback();
            }
            assertThat(first.get(5, SECONDS)).isTrue();
            assertThat(duplicate.get(5, SECONDS)).isFalse();
        }
        var run = engine.find(id).orElseThrow();
        assertThat(run.revision()).isEqualTo(3);
        assertThat(run.steps().get("work").output()).isEqualTo("first");
        assertThat(run.steps().get("later").dueAt()).isAfter(run.updatedAt().plusSeconds(3500));
        assertThat(engine.at(id, 3)).isEqualTo(run);
        assertThat(engine.claim("early", LEASE)).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3, 100})
    void aRenewingTenantCannotStallAnotherTenant(int weight) throws Exception {
        var engine = engine(Workflow.builder("mail", 1).step(work()).build());
        engine.configureTenant("first", new TenantPolicy(weight, 3));
        var priority = engine.submit(new Submission("first", "mail", 1, "held", ""));
        var available = engine.submit(new Submission("other", "mail", 1, "free", ""));
        try (var renewal = dataSource.getConnection();
                var sql = renewal.createStatement()) {
            renewal.setAutoCommit(false);
            sql.execute("SELECT FROM durque.tenants WHERE name = 'first' FOR SHARE");
            assertThat(engine.claim("ready", LEASE).orElseThrow().runId()).isEqualTo(available);
            renewal.rollback();
        }
        assertThat(engine.claim("resumed", LEASE).orElseThrow().runId()).isEqualTo(priority);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3, 4})
    void overlappingDispatchersSpendExactlyOneQuantumPerRotation(int weight) throws Exception {
        var priority = Workflow.builder("priority", 1).step(work()).build();
        var regular = Workflow.builder("regular", 1).step(work()).build();
        var first = engine(priority, regular);
        var second = engine(priority, regular);
        int window = 2 * (weight + 1);
        first.configureTenant("gold", new TenantPolicy(weight, window));
        first.configureTenant("silver", new TenantPolicy(1, window));
        for (int i = 0; i < window; i++) {
            first.submit(new Submission("gold", "priority", 1, "job-" + i, ""));
            first.submit(new Submission("silver", "regular", 1, "job-" + i, ""));
        }

        var order = new ArrayList<Lease>(window);
        while (order.size() < window) {
            var race =
                    raceClaim(
                            "INSERT:leader",
                            () -> first.claim("leader", LEASE).orElseThrow(),
                            second,
                            Instant.EPOCH,
                            List.of());
            order.add(race.leader());
            // A dispatcher that yielded the contested turn retries after the leader commits.
            var next = race.challenger().or(() -> second.claim("retry", LEASE));
            order.add(next.orElseThrow());
        }
        assertThat(order).extracting(Lease::runId).doesNotHaveDuplicates();
        for (int turn = 1; turn <= window; turn++) {
            assertThat(order.get(turn - 1).workflow())
                    .as("turn %d", turn)
                    .isEqualTo(turn % (weight + 1) == 0 ? "regular" : "priority");
        }
    }

    @ParameterizedTest
    @CsvSource({"1, 2", "2, 1"})
    void losingALatestSubmissionDoesNotPinTheUnusedDefinition(int winning, int losing)
            throws Exception {
        var first = engine(Workflow.builder("upgrade", winning).step(work()).build());
        var second = engine(Workflow.builder("upgrade", losing).step(work()).build());
        // Ensure the duplicate waits on the run key, not on creation of the tenant.
        first.configureTenant("rollout", new TenantPolicy(1, 10));
        var request = new Submission("rollout", "upgrade", 0, "same", "");
        try (var threads = Executors.newVirtualThreadPerTaskExecutor();
                var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            var winner = first.submit(connection, request);
            var duplicate = threads.submit(() -> second.submit(request));
            try {
                awaitWaiter(connection, Instant.EPOCH);
            } finally {
                connection.commit();
            }
            assertThat(duplicate.get(5, SECONDS)).isEqualTo(winner);
            assertThat(first.find(winner).orElseThrow().version()).isEqualTo(winning);
            assertThat(first.claim("original", LEASE).orElseThrow().runId()).isEqualTo(winner);
        }

        var revised =
                engine(
                        Workflow.builder("upgrade", losing)
                                .revision("revised")
                                .step(work())
                                .build());
        var next = revised.submit(new Submission("rollout", "upgrade", 0, "new", ""));
        assertThat(revised.find(next).orElseThrow().version()).isEqualTo(losing);
        assertThat(revised.claim("upgraded", LEASE).orElseThrow().runId()).isEqualTo(next);
    }

    private record Race<T>(T leader, Optional<Lease> challenger) {}

    private <T> Race<T> raceClaim(
            String gate,
            Callable<T> action,
            Durque other,
            Instant notBefore,
            List<Callable<Boolean>> peers)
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
                // Renewals share the tenant barrier; a peer must finish before we open the gate.
                for (var peer : peers) {
                    assertThat(threads.submit(peer).get(5, SECONDS)).isTrue();
                }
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
        return await().pollInSameThread()
                .pollDelay(Duration.ZERO)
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
