package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.Action;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Submission;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.WorkerObserver;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

class WorkerIT extends PostgresIT {
    private static WorkerConfig config(String id, int min, int max) {
        return new WorkerConfig(
                id, min, max, Duration.ofSeconds(3), Duration.ofMillis(50), Duration.ofSeconds(30));
    }

    private static final class Signals implements WorkerObserver {
        private final ThreadLocal<String> started = new ThreadLocal<>();
        private final ConcurrentLinkedQueue<String> outcomes = new ConcurrentLinkedQueue<>();
        private final CountDownLatch unavailable = new CountDownLatch(1);
        private volatile int active;

        @Override
        public void starting(String name, String step, boolean speculative, boolean compensation) {
            started.set(name + "." + step);
        }

        @Override
        public void attempt(
                String name,
                String step,
                boolean speculative,
                boolean compensation,
                Duration elapsed,
                String outcome) {
            if (Thread.currentThread().isVirtual() && (name + "." + step).equals(started.get())) {
                outcomes.add(started.get() + ":" + outcome);
            }
        }

        @Override
        public void concurrency(int limit, int active) {
            this.active = active;
        }

        @Override
        public void unavailable(Throwable failure) {
            unavailable.countDown();
        }
    }

    private static final class GatedAction implements Action {
        private final CountDownLatch entered;
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch interrupted = new CountDownLatch(1);

        GatedAction(int participants) {
            entered = new CountDownLatch(participants);
        }

        @Override
        public StepResult run(StepContext context) throws InterruptedException {
            entered.countDown();
            try {
                if (!release.await(15, SECONDS)) {
                    throw new IllegalStateException("action gate timed out");
                }
            } catch (InterruptedException lost) {
                interrupted.countDown();
                throw lost;
            }
            return StepResult.complete(context.step());
        }
    }

    @Test
    void runsOnlyAdmittedActionsInParallelAndPairsObserverCallbacksOnTheirVirtualThreads()
            throws Exception {
        var action = new GatedAction(2);
        var workflow =
                Workflow.builder("parallel", 1)
                        .step(Step.named("a", action))
                        .step(Step.named("b", action))
                        .step(Step.named("c", action))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("parallel", "parallel", 1, "key", ""));
        var observer = new Signals();
        try (Worker worker = engine.start(config("parallel", 2, 3), observer)) {
            try {
                assertThat(action.entered.await(10, SECONDS)).isTrue();
                assertThat(worker.active()).isEqualTo(2);
                await().atMost(10, SECONDS).until(() -> observer.active == 2);
                assertThat(engine.find(id).orElseThrow().steps().values())
                        .extracting(StepView::status)
                        .containsExactlyInAnyOrder(
                                StepStatus.RUNNING, StepStatus.RUNNING, StepStatus.READY);
            } finally {
                action.release.countDown();
            }
            await().atMost(10, SECONDS)
                    .until(() -> engine.find(id).orElseThrow().status() == RunStatus.SUCCEEDED);
            await().atMost(10, SECONDS).until(() -> worker.active() == 0);
            assertThat(worker.limit()).isEqualTo(3);
            worker.healthy(false);
            assertThat(worker.limit()).isEqualTo(2);
        }
        assertThat(observer.active).isZero();
        assertThat(observer.outcomes)
                .containsExactlyInAnyOrder(
                        "parallel.a:succeeded", "parallel.b:succeeded", "parallel.c:succeeded");
    }

    @Test
    void anActionCanRequestShutdownWithoutWaitingForItself() throws Exception {
        var owner = new CompletableFuture<Worker>();
        var returned = new CountDownLatch(1);
        var workflow =
                Workflow.builder("stop", 1)
                        .step(
                                Step.named(
                                        "first",
                                        context -> {
                                            owner.join().close();
                                            returned.countDown();
                                            return StepResult.complete("done");
                                        }))
                        .step(
                                Step.named("next", context -> StepResult.complete("next"))
                                        .after("first"))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("stop", "stop", 1, "request", ""));
        var worker = engine.start(config("stop", 1, 1));
        owner.complete(worker);
        assertThat(returned.await(10, SECONDS)).isTrue();
        worker.close();
        var steps = engine.find(id).orElseThrow().steps();
        assertThat(steps.get("first").output()).isEqualTo("done");
        assertThat(steps.get("next").status()).isEqualTo(StepStatus.READY);
    }

    @Test
    void renewsThroughoutGracefulShutdownWithoutClaimingTheNextStep() throws Exception {
        var action = new GatedAction(1);
        var workflow =
                Workflow.builder("drain", 1)
                        .step(Step.named("long", action))
                        .step(
                                Step.named("next", context -> StepResult.complete("next"))
                                        .after("long"))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("drain", "drain", 1, "request", ""));
        var lease = Duration.ofMillis(900);
        var worker =
                engine.start(
                        new WorkerConfig(
                                "drain",
                                1,
                                1,
                                lease,
                                Duration.ofMillis(100),
                                Duration.ofSeconds(5)));
        try {
            assertThat(action.entered.await(10, SECONDS)).isTrue();
            var firstExpiry = engine.nextDeadline().orElseThrow();
            var renewed =
                    CompletableFuture.runAsync(
                            () -> {
                                try {
                                    // Waiting for a new DB deadline proves renewal beyond the
                                    // original lease without sleeping.
                                    await().atMost(10, SECONDS)
                                            .until(() ->
                                                    engine.nextDeadline()
                                                            .filter(deadline ->
                                                                    deadline.isAfter(
                                                                            firstExpiry.plus(
                                                                                    lease)))
                                                            .isPresent());
                                    assertThat(engine.reconcile(1)).isZero();
                                } finally {
                                    action.release.countDown();
                                }
                            },
                            Thread::startVirtualThread);
            worker.close();
            renewed.get(10, SECONDS);
            assertThat(worker.active()).isZero();
            var steps = engine.find(id).orElseThrow().steps();
            assertThat(steps.get("long").status()).isEqualTo(StepStatus.SUCCEEDED);
            assertThat(steps.get("long").attempt()).isOne();
            assertThat(steps.get("next").status()).isEqualTo(StepStatus.READY);
        } finally {
            action.release.countDown();
            worker.close();
        }
    }

    @Test
    void durableDeadlinesWakeDelayedActionsAndRetryBothHandlerAndEffectFailuresBeforeTheNextPoll() {
        var workflow =
                Workflow.builder("delayed", 1)
                        .step(
                                Step.named(
                                                "send",
                                                context -> {
                                                    if (context.attempt() == 1) {
                                                        throw new IOException(
                                                                "temporary upstream failure");
                                                    }
                                                    if (context.attempt() == 2) {
                                                        return StepResult.complete("rejected")
                                                                .withEffect(connection -> {
                                                                    try (var statement =
                                                                            connection
                                                                                    .createStatement()) {
                                                                        statement.execute(
                                                                                "SELECT 1 / 0");
                                                                    }
                                                                });
                                                    }
                                                    return StepResult.complete("delivered");
                                                })
                                        .delay(Duration.ofMillis(300))
                                        .retry(3, Duration.ofMillis(200)))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("delayed", "delayed", 1, "request", ""));
        var due = engine.find(id).orElseThrow().steps().get("send").dueAt();
        var observer = new Signals();
        var config =
                new WorkerConfig(
                        "delayed",
                        1,
                        1,
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(30),
                        Duration.ofSeconds(1));
        try (Worker _ = engine.start(config, observer)) {
            await().atMost(10, SECONDS)
                    .until(() -> engine.find(id).orElseThrow().status() == RunStatus.SUCCEEDED);
        }
        assertThat(engine.history(id).get(1).at()).isAfterOrEqualTo(due);
        assertThat(engine.find(id).orElseThrow().steps().get("send").output())
                .isEqualTo("delivered");
        assertThat(observer.outcomes)
                .containsExactly(
                        "delayed.send:failed", "delayed.send:failed", "delayed.send:succeeded");
    }

    @Test
    void revokedActionIsInterruptedAndReportedLostRatherThanFailed() throws Exception {
        var action = new GatedAction(1);
        var workflow =
                Workflow.builder("revoked", 1)
                        .step(Step.named("slow", action).speculateAfter(Duration.ofMillis(100)))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("revoked", "revoked", 1, "request", ""));
        var observer = new Signals();
        try (Worker _ = engine.start(config("primary", 1, 1), observer)) {
            try {
                assertThat(action.entered.await(10, SECONDS)).isTrue();
                var hedge =
                        await().atMost(10, SECONDS)
                                .until(
                                        () -> engine.claim("hedge", Duration.ofSeconds(10)),
                                        Optional::isPresent)
                                .orElseThrow();
                assertThat(hedge.speculative()).isTrue();
                assertThat(engine.complete(hedge, StepResult.complete("winner"))).isTrue();
                assertThat(action.interrupted.await(10, SECONDS)).isTrue();
            } finally {
                action.release.countDown();
            }
        }
        assertThat(observer.outcomes).containsExactly("revoked.slow:lost");
        assertThat(engine.find(id).orElseThrow().steps().get("slow").output()).isEqualTo("winner");
    }

    @Test
    void recoversFromAStoreOutageWithoutRestartingTheWorker() throws Exception {
        var action = new GatedAction(1);
        var workflow =
                Workflow.builder("partition", 1)
                        .step(
                                Step.named(
                                                "send",
                                                context ->
                                                        context.attempt() == 1
                                                                ? action.run(context)
                                                                : StepResult.complete(
                                                                        "sent on "
                                                                                + context
                                                                                        .attempt()))
                                        .retry(2, Duration.ZERO))
                        .build();
        try (var proxy = new ChaosProxy(jdbcUrl)) {
            var source = new PGSimpleDataSource();
            source.setURL(proxy.jdbcUrl());
            source.setUser(username);
            source.setPassword(password);
            var engine = new Durque(source, List.of(workflow));
            var id = engine.submit(new Submission("partition", "partition", 1, "request", ""));
            var observer = new Signals();
            proxy.partition();
            var config =
                    new WorkerConfig(
                            "partition",
                            1,
                            1,
                            Duration.ofMillis(1500),
                            Duration.ofMillis(100),
                            Duration.ofSeconds(1));
            try (Worker _ = engine.start(config, observer)) {
                try {
                    assertThat(observer.unavailable.await(10, SECONDS)).isTrue();
                    proxy.heal();
                    assertThat(action.entered.await(10, SECONDS)).isTrue();
                    proxy.partition();
                    assertThat(action.interrupted.await(10, SECONDS)).isTrue();
                } finally {
                    proxy.heal();
                    action.release.countDown();
                }
                await().atMost(10, SECONDS)
                        .until(() -> engine.find(id).orElseThrow().status() == RunStatus.SUCCEEDED);
            }
            assertThat(observer.outcomes)
                    .containsExactly("partition.send:lost", "partition.send:succeeded");
            assertThat(engine.find(id).orElseThrow().steps().get("send").output())
                    .isEqualTo("sent on 2");
        }
    }

    @Test
    void commitErrorsDoNotCauseAnUnfoundedFailureTransition() throws Exception {
        var workflow =
                Workflow.builder("commit", 1)
                        .step(
                                Step.named(
                                                "write",
                                                context ->
                                                        StepResult.complete("ok")
                                                                .withEffect(connection -> {
                                                                    // Both statements succeed.
                                                                    // PostgreSQL discovers the
                                                                    // violation only during COMMIT.
                                                                    try (var statement =
                                                                            connection
                                                                                    .createStatement()) {
                                                                        statement.execute(
                                                                                "CREATE TEMP TABLE pending (id int UNIQUE DEFERRABLE INITIALLY DEFERRED) ON COMMIT DROP");
                                                                        statement.execute(
                                                                                "INSERT INTO pending VALUES (1), (1)");
                                                                    }
                                                                }))
                                        .retry(1, Duration.ZERO))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("commit", "commit", 1, "request", ""));
        var observer = new Signals();
        try (Worker _ = engine.start(WorkerConfig.defaults("commit"), observer)) {
            assertThat(observer.unavailable.await(10, SECONDS)).isTrue();
        }
        assertThat(observer.outcomes).containsExactly("commit.write:lost");
        // Reconciliation, not a second transaction from the worker, owns the uncertain lease.
        assertThat(engine.find(id).orElseThrow().steps().get("write").status())
                .isEqualTo(StepStatus.RUNNING);
    }
}
