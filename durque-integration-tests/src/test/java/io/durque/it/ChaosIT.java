package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.durque.DurqueException;
import io.durque.LostLeaseException;
import io.durque.RunStatus;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.postgresql.PGConnection;

@Execution(ExecutionMode.SAME_THREAD)
class ChaosIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofSeconds(30);

    @BeforeAll
    void createLedger() throws SQLException {
        // No uniqueness constraint: duplicate effects must be visible, not rejected by the ledger.
        try (var connection = dataSource.getConnection();
                var sql = connection.createStatement()) {
            sql.execute("CREATE TABLE chaos_effects (run_id uuid NOT NULL, entry text NOT NULL)");
        }
    }

    @Test
    void killedWorkerLeavesOnlyCommittedPagesAndAReplacementResumes(@TempDir Path directory)
            throws Exception {
        var workflow = ChaosWorker.copy(SqlEffect.NONE);
        var engine = new Durque(dataSource, List.of(workflow));
        var id = submit(engine, workflow);
        var pending = directory.resolve("pending");
        var log = directory.resolve("child.log");
        var child = launch(pending, log);
        try {
            await().atMost(20, SECONDS).until(() -> Files.exists(pending) || !child.isAlive());
            if (!child.isAlive()) {
                throw new AssertionError("Worker exited before kill: " + Files.readString(log));
            }
            assertThat(entries(id)).containsExactly("page-1");
        } finally {
            child.destroyForcibly();
            assertThat(child.waitFor(5, SECONDS)).as("child JVM stopped").isTrue();
        }
        assertThat(child.exitValue()).isNotZero();
        var interrupted = engine.find(id).orElseThrow().steps().get("copy");
        assertThat(interrupted.status()).isEqualTo(StepStatus.RUNNING);
        assertThat(interrupted.attempt()).isOne();
        assertThat(interrupted.checkpoint()).isEqualTo("page-1");
        assertThat(entries(id)).containsExactly("page-1");

        var replacement = engine.start(ChaosWorker.config("replacement"));
        try (replacement) {
            await().atMost(12, SECONDS)
                    .until(() -> engine.find(id).orElseThrow().status().terminal());
        }
        var recovered = engine.find(id).orElseThrow();
        assertThat(recovered.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(recovered.steps().get("copy").attempt()).isEqualTo(2);
        assertThat(recovered.steps().get("copy").output()).isEqualTo("resumed after page-1");
        assertThat(entries(id)).containsExactly("page-1", "page-2");
    }

    private Process launch(Path pending, Path log) throws IOException {
        // Failsafe may expose only the booter JAR via java.class.path.
        var classpath =
                System.getProperty(
                        "surefire.test.class.path", System.getProperty("java.class.path"));
        var process =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "-cp",
                        classpath,
                        ChaosWorker.class.getName(),
                        pending.toAbsolutePath().toString());
        process.environment().put("CHAOS_URL", jdbcUrl);
        process.environment().put("CHAOS_USER", username);
        process.environment().put("CHAOS_PASSWORD", password);
        return process.redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    @Test
    void postgresTerminatingTheCommittingBackendRollsBackBothChanges() throws Exception {
        var workflow = debit("chaos-backend");
        var engine =
                new Durque(ChaosWorker.connections(jdbcUrl, username, password), List.of(workflow));
        var id = submit(engine, workflow);
        var lease = engine.claim("writer", LEASE).orElseThrow();
        var result = engine.invoke(lease);
        var interrupted =
                result.withEffect(connection -> {
                    result.effect().apply(connection);
                    int pid = connection.unwrap(PGConnection.class).getBackendPID();
                    try (var admin = dataSource.getConnection();
                            var kill =
                                    admin.prepareStatement(
                                            "SELECT pg_terminate_backend(?, 3000)")) {
                        kill.setInt(1, pid);
                        try (var rows = kill.executeQuery()) {
                            assertThat(rows.next()).isTrue();
                            assertThat(rows.getBoolean(1))
                                    .as("PostgreSQL terminated the writer")
                                    .isTrue();
                        }
                    }
                });
        assertThatThrownBy(() -> engine.complete(lease, interrupted))
                .isInstanceOf(DurqueException.class);
        assertThat(entries(id)).isEmpty();
        assertThat(engine.find(id).orElseThrow().steps().get("debit").status())
                .isEqualTo(StepStatus.RUNNING);
        assertThat(engine.complete(lease, result)).isTrue();
        assertDebited(engine, id);
    }

    @Test
    void databaseRefusingNewSessionsLeavesQueuedWorkAvailableAfterRecovery() throws Exception {
        var workflow = debit("chaos-refusal");
        // Unpooled: the engine must establish a new session after the server closes admission.
        var engine =
                new Durque(ChaosWorker.connections(jdbcUrl, username, password), List.of(workflow));
        var id = submit(engine, workflow);
        var maintenance = ChaosWorker.connections(ADMIN_URL, username, password);
        try (var admin = maintenance.getConnection();
                var sql = admin.createStatement()) {
            String database =
                    sql.enquoteIdentifier(jdbcUrl.substring(jdbcUrl.lastIndexOf('/') + 1), true);
            sql.execute("ALTER DATABASE " + database + " ALLOW_CONNECTIONS false");
            try {
                assertThatThrownBy(() -> engine.claim("offline", LEASE))
                        .isInstanceOf(DurqueException.class)
                        .cause()
                        .isInstanceOfSatisfying(
                                SQLException.class,
                                failure -> assertThat(failure.getSQLState()).isEqualTo("55000"));
            } finally {
                sql.execute("ALTER DATABASE " + database + " ALLOW_CONNECTIONS true");
            }
        }
        var lease = engine.claim("back-online", LEASE).orElseThrow();
        assertThat(lease.attempt()).isOne();
        assertThat(engine.complete(lease, engine.invoke(lease))).isTrue();
        assertDebited(engine, id);
    }

    @Test
    void partitionCutsAnOpenTransactionAndTheReconnectedOwnerIsFenced() throws Exception {
        var workflow = debit("chaos-partition");
        var healthy = new Durque(dataSource, List.of(workflow));
        var id = submit(healthy, workflow);
        try (var link = new ChaosProxy(jdbcUrl)) {
            var isolated =
                    new Durque(
                            ChaosWorker.connections(link.jdbcUrl(), username, password),
                            List.of(workflow));
            var stale = isolated.claim("isolated", Duration.ofSeconds(2)).orElseThrow();
            var result = isolated.invoke(stale);
            var interrupted =
                    result.withEffect(connection -> {
                        result.effect().apply(connection);
                        try {
                            link.partition();
                        } catch (IOException e) {
                            throw new AssertionError("Cannot cut TCP link", e);
                        }
                    });
            assertThatThrownBy(() -> isolated.complete(stale, interrupted))
                    .isInstanceOf(DurqueException.class);
            assertThatThrownBy(() -> isolated.heartbeat(stale, LEASE))
                    .isInstanceOf(DurqueException.class);
            assertThat(entries(id)).isEmpty();

            var current =
                    await().atMost(10, SECONDS)
                            .until(() -> healthy.claim("healthy", LEASE), Optional::isPresent)
                            .orElseThrow();
            assertThat(current.runId()).isEqualTo(id);
            assertThat(current.attempt()).isEqualTo(2);
            assertThat(current.fence()).isGreaterThan(stale.fence());
            link.heal();
            assertThat(isolated.heartbeat(stale, LEASE)).isFalse();
            assertThatThrownBy(() ->
                            isolated.checkpoint(
                                    stale, "obsolete", ChaosWorker.append(id, "obsolete")))
                    .isInstanceOf(LostLeaseException.class);
            assertThat(isolated.complete(stale, result)).isFalse();
            assertThat(isolated.fail(stale, new IOException("late failure"))).isFalse();
            assertThat(entries(id)).isEmpty();
            assertThat(healthy.complete(current, healthy.invoke(current))).isTrue();
            assertDebited(isolated, id);
        }
    }

    @Test
    void concurrentDeliveriesOfTheSameLeaseCommitExactlyOneDebit() throws Exception {
        var workflow = debit("chaos-duplicate");
        var first = new Durque(dataSource, List.of(workflow));
        var second = new Durque(dataSource, List.of(workflow));
        var id = submit(first, workflow);
        var lease = first.claim("duplicate", LEASE).orElseThrow();
        var ready = new CyclicBarrier(2);
        var pool = Executors.newVirtualThreadPerTaskExecutor();
        try {
            var left = pool.submit(() -> deliver(first, lease, ready));
            var right = pool.submit(() -> deliver(second, lease, ready));
            assertThat(List.of(left.get(10, SECONDS), right.get(10, SECONDS)))
                    .containsExactlyInAnyOrder(true, false);
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(5, SECONDS)).as("delivery threads stopped").isTrue();
        }
        assertDebited(first, id);
    }

    private static boolean deliver(Durque engine, Lease lease, CyclicBarrier ready)
            throws Exception {
        var result = engine.invoke(lease);
        ready.await(5, SECONDS);
        return engine.complete(lease, result);
    }

    private static Workflow debit(String name) {
        return Workflow.builder(name, 1)
                .step(
                        Step.named(
                                        "debit",
                                        context ->
                                                StepResult.complete("paid")
                                                        .withEffect(
                                                                ChaosWorker.append(
                                                                        context.runId(), "debit")))
                                .retry(3, Duration.ZERO))
                .build();
    }

    private static UUID submit(Durque engine, Workflow workflow) {
        return engine.submit(
                new Submission(workflow.name(), workflow.name(), 1, "request", "input"));
    }

    private void assertDebited(Durque engine, UUID id) throws SQLException {
        var run = engine.find(id).orElseThrow();
        assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(run.steps().get("debit").output()).isEqualTo("paid");
        assertThat(entries(id)).containsExactly("debit");
    }

    private List<String> entries(UUID id) throws SQLException {
        try (var connection = dataSource.getConnection();
                var query =
                        connection.prepareStatement(
                                "SELECT entry FROM chaos_effects WHERE run_id = ? ORDER BY entry")) {
            query.setObject(1, id);
            try (var rows = query.executeQuery()) {
                var entries = new ArrayList<String>();
                while (rows.next()) {
                    entries.add(rows.getString(1));
                }
                return entries;
            }
        }
    }
}
