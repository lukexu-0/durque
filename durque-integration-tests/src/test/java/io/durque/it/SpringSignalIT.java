package io.durque.it;

import static io.durque.it.WorkerIT.single;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.transaction.TransactionDefinition.PROPAGATION_NESTED;
import static org.springframework.transaction.TransactionDefinition.PROPAGATION_REQUIRES_NEW;
import static org.springframework.transaction.support.AbstractPlatformTransactionManager.SYNCHRONIZATION_NEVER;

import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Worker;
import io.durque.WorkerObserver;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.spring.DurqueClient;
import io.micrometer.observation.ObservationRegistry;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.AbstractQueuedSynchronizer;
import java.util.concurrent.locks.LockSupport;
import javax.sql.DataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DelegatingDataSource;
import org.springframework.transaction.support.TransactionTemplate;

@Execution(ExecutionMode.SAME_THREAD)
class SpringSignalIT extends PostgresIT {
    private Polls polls;
    private Durque engine;
    private DurqueClient client;
    private TransactionTemplate host;

    @BeforeEach
    void configure() {
        polls = new Polls(dataSource);
        var flow =
                Workflow.builder("mail", 1)
                        .step(Step.named("deliver", c -> StepResult.complete(c.input())))
                        .build();
        engine = new Durque(polls, List.of(flow));
        client = new DurqueClient(engine, polls, ObservationRegistry.NOOP);
        host = new TransactionTemplate(new DataSourceTransactionManager(polls));
    }

    private Worker start() {
        return engine.start(single("mail", 30_000, 120_000), polls);
    }

    private TransactionTemplate propagation(int behavior) {
        var tx = new TransactionTemplate(host.getTransactionManager());
        tx.setPropagationBehavior(behavior);
        return tx;
    }

    private static Submission request(String key) {
        return new Submission("orders", "mail", 1, key, key);
    }

    private UUID discard(TransactionTemplate tx, String key) {
        return tx.execute(status -> {
            var id = client.submit(request(key));
            status.setRollbackOnly();
            return id;
        });
    }

    private void delivered(UUID id) {
        await().atMost(5, SECONDS)
                .until(() -> engine.find(id).orElseThrow().status() == RunStatus.SUCCEEDED);
    }

    @Test
    void onlyTheCommittedBatchWakesTheIdleWorker() {
        var second = new DurqueClient(engine, polls, ObservationRegistry.NOOP);
        try (var _ = start()) {
            int idle = polls.idle();
            var discarded = discard(host, "discard");
            assertThat(engine.find(discarded)).isEmpty();
            assertThat(polls.idle()).isEqualTo(idle);

            var batch =
                    host.execute(status -> {
                        var first = client.submit(request("one"));
                        var next = second.submit(request("two"));
                        assertThat(engine.find(first)).isEmpty();
                        assertThat(engine.find(next)).isEmpty();
                        assertThat(polls.idle()).isEqualTo(idle);
                        return List.of(first, next);
                    });
            batch.forEach(this::delivered);
        }
    }

    @Test
    void requiresNewWakesIndependentlyAndRestoresTheOuterNotification() {
        var independent = propagation(PROPAGATION_REQUIRES_NEW);
        // Publish the shared workflow definition before opening overlapping transactions.
        var seed = client.submit(request("seed"));
        try (var _ = start()) {
            delivered(seed);
            polls.idle();
            var outer =
                    host.execute(status -> {
                        var pending = client.submit(request("outer"));
                        var inner =
                                independent.execute(innerStatus ->
                                        client.submit(
                                                new Submission(
                                                        "returns", "mail", 1, "inner", "inner")));
                        delivered(inner);
                        polls.idle();
                        assertThat(engine.find(pending)).isEmpty();
                        return pending;
                    });
            delivered(outer);
        }
    }

    @Test
    void rollingBackASavepointDiscardsOnlyItsOwnNotification() {
        var nested = propagation(PROPAGATION_NESTED);
        try (var _ = start()) {
            int idle = polls.idle();
            var discarded = host.execute(status -> discard(nested, "nested"));
            assertThat(engine.find(discarded)).isEmpty();
            assertThat(polls.idle()).isEqualTo(idle);

            var committed =
                    host.execute(status -> {
                        discard(nested, "before");
                        var pending = client.submit(request("keep"));
                        discard(nested, "after");
                        assertThat(polls.idle()).isEqualTo(idle);
                        return pending;
                    });
            delivered(committed);
        }
    }

    @Test
    void unsynchronizedTransactionsWaitForPollingOrTheNextStandalonePublication() {
        var manager = new DataSourceTransactionManager(polls);
        manager.setTransactionSynchronization(SYNCHRONIZATION_NEVER);
        var unsynchronized = new TransactionTemplate(manager);
        try (var _ = start()) {
            int idle = polls.idle();
            var pending = unsynchronized.execute(status -> client.submit(request("quiet")));
            assertThat(engine.find(pending).orElseThrow().status()).isEqualTo(RunStatus.RUNNING);
            assertThat(polls.idle()).isEqualTo(idle);
            var standalone = client.submit(request("standalone"));
            delivered(pending);
            delivered(standalone);
        }
    }

    // Count only dispatcher's checkouts. A zero active count alone would race the initial claim
    // and deadline probe; wait for the dispatch thread to park on its timed semaphore instead.
    private static final class Polls extends DelegatingDataSource implements WorkerObserver {
        private final AtomicInteger checkouts = new AtomicInteger();
        private volatile Thread dispatcher;

        Polls(DataSource source) {
            super(source);
        }

        @Override
        public void concurrency(int limit, int active) {
            if (dispatcher == null) {
                dispatcher = Thread.currentThread();
            }
        }

        @Override
        public Connection getConnection() throws SQLException {
            if (Thread.currentThread() == dispatcher) {
                checkouts.incrementAndGet();
            }
            return super.getConnection();
        }

        int idle() {
            await().atMost(5, SECONDS)
                    .pollInterval(Duration.ofMillis(10))
                    .until(() ->
                            dispatcher != null
                                    && dispatcher.getState() == Thread.State.TIMED_WAITING
                                    && LockSupport.getBlocker(dispatcher)
                                            instanceof AbstractQueuedSynchronizer);
            return checkouts.get();
        }
    }
}
