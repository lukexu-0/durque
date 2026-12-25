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
    }
}
