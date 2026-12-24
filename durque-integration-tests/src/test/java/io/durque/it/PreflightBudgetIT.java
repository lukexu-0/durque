package io.durque.it;

import static io.durque.it.WorkerIT.single;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Worker;
import io.durque.it.WorkerIT.Job;
import io.durque.postgres.Durque;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DelegatingDataSource;

class PreflightBudgetIT extends PostgresIT {
    private static final String LOCK = "SELECT pg_advisory_xact_lock(83)";
    private static final String BLOCKED =
            """
            SELECT FROM pg_locks WHERE NOT granted
            AND pg_backend_pid() = ANY (pg_blocking_pids(pid))
            """;

    @Test
    void watchdogInterruptsPreflightRenewalCheckoutAfterDelayedClaimReply() throws Exception {
        Durque.migrate(dataSource);
        jdbc.execute(
                """
                CREATE FUNCTION delay_preflight_reply() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM pg_advisory_xact_lock(83);
                    RETURN NEW;
                END; $$;
                CREATE CONSTRAINT TRIGGER delay_preflight_reply AFTER INSERT ON durque.attempts
                    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW
                    WHEN (NEW.worker = 'preflight' AND NEW.status = 'ACTIVE')
                    EXECUTE FUNCTION delay_preflight_reply()
                """);

        var pool = new PreflightPool();
        var calls = new AtomicInteger();
        var invokedAttempt = new AtomicInteger();
        var send =
                Step.named(
                                "send",
                                context -> {
                                    calls.incrementAndGet();
                                    invokedAttempt.set(context.attempt());
                                    return StepResult.complete("sent");
                                })
                        .retry(2, Duration.ZERO);
        var job = new Job(pool, "preflight", send);
        var config = single("preflight", 1200, 50);

        try (var blocker = dataSource.getConnection();
                var statement = blocker.createStatement()) {
            blocker.setAutoCommit(false);
            statement.execute(LOCK);
            Worker worker = job.start(config);
            try {
                await().pollInSameThread()
                        .atMost(5, SECONDS)
                        .during(config.lease().dividedBy(3).plusMillis(100))
                        .until(() -> blocked(statement));

                blocker.commit();
                await().pollInSameThread().atMost(5, SECONDS).until(() -> !blocked(statement));
                assertThat(pool.checkoutEntered.await(5, SECONDS)).isTrue();
                assertThat(pool.checkoutInterrupted.await(3, SECONDS)).isTrue();

                var run = job.terminal(10);
                assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
                assertThat(run.steps().get("send").attempt()).isEqualTo(2);
                assertThat(calls).hasValue(1);
                assertThat(invokedAttempt).hasValue(2);
            } finally {
                pool.releaseCheckout.countDown();
                try {
                    blocker.rollback();
                } finally {
                    CompletableFuture.runAsync(worker::close, Thread::startVirtualThread)
                            .get(5, SECONDS);
                }
            }
        }
        assertThat(job.outcomes)
                .containsExactly("unpaired:preflight.send:lost", "preflight.send:succeeded");
    }

    private static boolean blocked(java.sql.Statement statement) throws SQLException {
        try (var rows = statement.executeQuery(BLOCKED)) {
            return rows.next();
        }
    }

    private final class PreflightPool extends DelegatingDataSource {
        private final CountDownLatch checkoutEntered = new CountDownLatch(1);
        private final CountDownLatch checkoutInterrupted = new CountDownLatch(1);
        private final CountDownLatch releaseCheckout = new CountDownLatch(1);
        private final AtomicBoolean firstPreflightCheckout = new AtomicBoolean();

        PreflightPool() {
            super(PreflightBudgetIT.this.dataSource);
        }

        @Override
        public Connection getConnection() throws SQLException {
            String thread = Thread.currentThread().getName();
            if (thread.startsWith("durque-action-preflight-")
                    && firstPreflightCheckout.compareAndSet(false, true)) {
                checkoutEntered.countDown();
                try {
                    if (!releaseCheckout.await(10, SECONDS)) {
                        throw new SQLException("preflight checkout gate timed out");
                    }
                } catch (InterruptedException interrupted) {
                    checkoutInterrupted.countDown();
                    Thread.currentThread().interrupt();
                    throw new SQLException("preflight checkout interrupted", interrupted);
                }
            }
            return super.getConnection();
        }
    }
}
