package io.durque.it;

import static io.durque.it.WorkerIT.expect;
import static io.durque.it.WorkerIT.single;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.WorkerObserver;
import io.durque.it.WorkerIT.Gate;
import io.durque.it.WorkerIT.Job;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DelegatingDataSource;

class WorkerResilienceIT extends PostgresIT {
    private static final String LOCK = "SELECT pg_advisory_xact_lock(29)";

    @Test
    void aStuckRenewalObserverCannotMultiplyOrPreventRecovery() throws Exception {
        var action = new Gate(1);
        var send =
                Step.named(
                                "send",
                                ctx ->
                                        ctx.attempt() == 1
                                                ? action.run(ctx)
                                                : StepResult.complete("retried"))
                        .retry(2, Duration.ZERO);
        var job = new Job(dataSource, "stalled", send);
        jdbc.execute(
                """
                CREATE FUNCTION reject_renewal() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    RAISE EXCEPTION 'renewal unavailable';
                END; $$;
                CREATE TRIGGER reject_renewal BEFORE UPDATE OF expires_at ON durque.attempts
                    FOR EACH ROW WHEN (NEW.worker = 'stalled' AND NEW.attempt = 1)
                    EXECUTE FUNCTION reject_renewal()
                """);
        var reports = new AtomicInteger();
        var release = new CountDownLatch(1);
        var cancelled = new CountDownLatch(1);
        var observer =
                new WorkerObserver() {
                    @Override
                    public void unavailable(Throwable failure) {
                        reports.incrementAndGet();
                        try {
                            release.await(15, SECONDS);
                        } catch (InterruptedException stopped) {
                            cancelled.countDown();
                            Thread.currentThread().interrupt();
                        }
                    }
                };
        try (var _ = job.engine.start(single("stalled", 1000, 50), observer)) {
            try (action) {
                expect(action.entered);
                expect(action.interrupted);
                expect(cancelled);
            } finally {
                release.countDown();
            }
            assertThat(job.terminal(10).status()).isEqualTo(RunStatus.SUCCEEDED);
        }
        assertThat(reports).hasValue(1);
        assertThat(job.step("send").output()).isEqualTo("retried");
    }

    @Test
    void aContextReturnedAfterTheWatchdogFiresCannotStartTheHandler() throws Exception {
        var gate = new ContextGate();
        var calls = new AtomicInteger();
        var send =
                Step.named(
                        "send",
                        ctx -> {
                            calls.incrementAndGet();
                            return StepResult.complete("sent");
                        });
        var job = new Job(gate, "delayedContext", send);
        try (var blocker = dataSource.getConnection();
                var sql = blocker.createStatement()) {
            blocker.setAutoCommit(false);
            sql.execute(LOCK);
            try (var _ = job.engine.start(single("sender", 1000, 50), gate)) {
                try {
                    await().pollInSameThread()
                            .atMost(5, SECONDS)
                            .until(() -> {
                                try (var rows =
                                        sql.executeQuery(
                                                """
                                                SELECT FROM pg_locks WHERE NOT granted
                                                AND pg_backend_pid() = ANY (pg_blocking_pids(pid))
                                                """)) {
                                    return rows.next();
                                }
                            });
                    // Hold a renewal open. Once released, the context query will see a live
                    // lease, but the local watchdog has irrevocably given up on this attempt.
                    assertThat(
                                    sql.executeUpdate(
                                            """
                                            UPDATE durque.attempts SET expires_at = clock_timestamp() + interval '1 minute'
                                            WHERE worker = 'sender' AND status = 'ACTIVE'
                                            """))
                            .isOne();
                    expect(gate.fenced);
                } finally {
                    blocker.commit();
                }
            }
        }
        assertThat(gate.failure).isNull();
        assertThat(gate.outcome).isEqualTo("lost");
        assertThat(calls).hasValue(0);
    }

    private final class ContextGate extends DelegatingDataSource implements WorkerObserver {
        private final CountDownLatch fenced = new CountDownLatch(1);
        private volatile Thread loading;
        private String outcome;
        private Throwable failure;

        ContextGate() {
            super(WorkerResilienceIT.this.dataSource);
        }

        @Override
        public void starting(
                String workflow, String step, boolean speculative, boolean compensation) {
            loading = Thread.currentThread();
        }

        @Override
        public Connection getConnection() throws SQLException {
            if (Thread.currentThread() == loading) {
                loading = null;
                // Model a pool that finishes checkout despite interruption. Run the gate on a
                // separate connection so interrupting the action doesn't close the JDBC socket.
                var checkout =
                        CompletableFuture.runAsync(
                                () -> jdbc.execute(LOCK), Thread::startVirtualThread);
                try {
                    checkout.get();
                } catch (InterruptedException lost) {
                    fenced.countDown();
                    checkout.join();
                } catch (ExecutionException unavailable) {
                    throw new SQLException(unavailable.getCause());
                }
            }
            return super.getConnection();
        }

        @Override
        public void unavailable(Throwable unavailable) {
            failure = unavailable;
        }

        @Override
        public void attempt(
                String workflow,
                String step,
                boolean speculative,
                boolean compensation,
                Duration elapsed,
                String result) {
            outcome = result;
        }
    }
}
