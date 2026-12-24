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
