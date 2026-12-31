package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.Action;
import io.durque.RunStatus;
import io.durque.RunView;
import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.WorkerObserver;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.ds.PGSimpleDataSource;

class WorkerIT extends PostgresIT {
    static WorkerConfig single(String id, long leaseMs, long pollMs) {
        var lease = Duration.ofMillis(leaseMs);
        return new WorkerConfig(id, 1, 1, lease, Duration.ofMillis(pollMs), Duration.ofSeconds(1));
    }

    static void expect(CountDownLatch signal) throws InterruptedException {
        assertThat(signal.await(10, SECONDS)).isTrue();
    }

    static final class Job implements WorkerObserver {
        final Durque engine;
        final UUID id;
        final ConcurrentLinkedQueue<String> outcomes = new ConcurrentLinkedQueue<>();
        final CountDownLatch unavailable = new CountDownLatch(1);
        private final ThreadLocal<String> started = new ThreadLocal<>();
        private volatile int active;

        Job(DataSource source, String name, Step.Builder... steps) {
            var flow = Workflow.builder(name, 1);
            for (var step : steps) {
                flow.step(step);
            }
            engine = new Durque(source, List.of(flow.build()));
            id = engine.submit(new Submission(name, name, 1, "request", ""));
        }

        Worker start(WorkerConfig config) {
            return engine.start(config, this);
        }

        RunView run() {
            return engine.find(id).orElseThrow();
        }

        StepView step(String name) {
            return run().steps().get(name);
        }

        RunView terminal(int seconds) {
            return await().atMost(seconds, SECONDS)
                    .until(this::run, view -> view.status().terminal());
        }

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
            var key = name + "." + step;
            if (Thread.currentThread().isVirtual()) {
                outcomes.add((key.equals(started.get()) ? "" : "unpaired:") + key + ":" + outcome);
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

    static final class Gate implements Action, AutoCloseable {
        final CountDownLatch entered;
        final CountDownLatch interrupted = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);

        Gate(int participants) {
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

        @Override
        public void close() {
            release.countDown();
        }
    }

    @Test
    void anAdmissionWindowRespectsWeightsQuotasAndTheLastFreeSlot() throws Exception {
        var gate = new Gate(4);
        var flow = Workflow.builder("rotation", 1).step(Step.named("send", gate)).build();
        var engine = new Durque(dataSource, List.of(flow));
        engine.configureTenant("limited", new TenantPolicy(1, 1));
        engine.configureTenant("ordinary", new TenantPolicy(1, 2));
        engine.configureTenant("priority", new TenantPolicy(2, 2));
        var first = engine.submit(new Submission("limited", "rotation", 1, "a", ""));
        var blocked = engine.submit(new Submission("limited", "rotation", 1, "b", ""));
        var second = engine.submit(new Submission("ordinary", "rotation", 1, "c", ""));
        var third = engine.submit(new Submission("priority", "rotation", 1, "d", ""));
        var fourth = engine.submit(new Submission("priority", "rotation", 1, "e", ""));
        var next = engine.submit(new Submission("tail", "rotation", 1, "f", ""));
        var window =
                new WorkerConfig(
                        "window",
                        4,
                        4,
                        Duration.ofSeconds(30),
                        Duration.ofMillis(50),
                        Duration.ofSeconds(1));
        try (var worker = engine.start(window)) {
            try (gate) {
                expect(gate.entered);
                assertThat(worker.active()).isEqualTo(4);
                for (var id : List.of(first, second, third, fourth)) {
                    assertThat(engine.at(id, 1).steps().get("send").status())
                            .isEqualTo(StepStatus.READY);
                    assertThat(engine.at(id, 2).steps().get("send").status())
                            .isEqualTo(StepStatus.RUNNING);
                    assertThat(engine.history(id).getLast().detail()).isEqualTo("window");
                }
                for (var id : List.of(blocked, next)) {
                    assertThat(engine.find(id).orElseThrow().steps().get("send").status())
                            .isEqualTo(StepStatus.READY);
                }
            }
            await().atMost(10, SECONDS)
                    .until(() ->
                            engine.find(blocked).orElseThrow().status().terminal()
                                    && engine.find(next).orElseThrow().status().terminal());
        }
        for (var id : List.of(first, second, third, fourth, blocked, next)) {
            var run = engine.find(id).orElseThrow();
            assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
            assertThat(run.steps().get("send").attempt()).isOne();
        }
    }

    @Test
    void onlyAdmittedActionsRunAndPairCallbacksOnTheirVirtualThreads() throws Exception {
        var gate = new Gate(2);
        var a = Step.named("a", gate);
        var job = new Job(dataSource, "parallel", a, Step.named("b", gate), Step.named("c", gate));
        var config =
                new WorkerConfig(
                        "parallel",
                        2,
                        3,
                        Duration.ofSeconds(3),
                        Duration.ofMillis(50),
                        Duration.ofSeconds(30));
        try (var worker = job.start(config)) {
            try (gate) {
                expect(gate.entered);
                assertThat(worker.active()).isEqualTo(2);
                await().atMost(10, SECONDS).until(() -> job.active == 2);
                assertThat(job.run().steps().values())
                        .extracting(StepView::status)
                        .containsExactlyInAnyOrder(
                                StepStatus.RUNNING, StepStatus.RUNNING, StepStatus.READY);
            }
            assertThat(job.terminal(10).status()).isEqualTo(RunStatus.SUCCEEDED);
            await().atMost(10, SECONDS).until(() -> worker.active() == 0);
            assertThat(worker.limit()).isEqualTo(3);
            worker.healthy(false);
            assertThat(worker.limit()).isEqualTo(2);
        }
        assertThat(job.active).isZero();
        assertThat(job.outcomes)
                .containsExactlyInAnyOrder(
                        "parallel.a:succeeded", "parallel.b:succeeded", "parallel.c:succeeded");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void shutdownKeepsRenewingOnlyTheAdmittedAction(boolean fromAction) throws Exception {
        var owner = new CompletableFuture<Worker>();
        var gate = new Gate(1);
        Action first =
                ctx -> {
                    if (fromAction) {
                        owner.join().close();
                    }
                    gate.run(ctx);
                    return StepResult.complete("done");
                };
        var name = fromAction ? "stop" : "drain";
        var next = Step.named("next", ctx -> StepResult.complete("next")).after("first");
        var job = new Job(dataSource, name, Step.named("first", first), next);
        var config = single(name, 900, 100);
        var worker = job.start(config);
        owner.complete(worker);
        CompletableFuture<Void> closing = null;
        try (gate) {
            expect(gate.entered);
            var beyond = job.engine.nextDeadline().orElseThrow().plus(config.lease());
            closing = CompletableFuture.runAsync(worker::close, Thread::startVirtualThread);
            await().atMost(10, SECONDS)
                    .until(() -> job.engine.nextDeadline().orElseThrow().isAfter(beyond));
            assertThat(job.engine.reconcile(1)).isZero();
        } finally {
            if (closing == null) {
                closing = CompletableFuture.runAsync(worker::close, Thread::startVirtualThread);
            }
            closing.get(10, SECONDS);
        }
        assertThat(worker.active()).isZero();
        var step = job.step("first");
        assertThat(step.status()).isEqualTo(StepStatus.SUCCEEDED);
        assertThat(step.attempt()).isOne();
        assertThat(step.output()).isEqualTo("done");
        assertThat(job.step("next").status()).isEqualTo(StepStatus.READY);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void delaysAndBothKindsOfRetryRespectEveryDurableTimerBeforeTheNextPoll(boolean effectFirst) {
        Action send =
                ctx -> {
                    if (ctx.attempt() == 3) {
                        return StepResult.complete("delivered");
                    }
                    if ((ctx.attempt() == 1) != effectFirst) {
                        throw new IOException("temporary upstream failure");
                    }
                    return StepResult.complete("rejected")
                            .withEffect(c -> {
                                try (var sql = c.createStatement()) {
                                    sql.execute("SELECT 1 / 0");
                                }
                            });
                };
        var step =
                Step.named("send", send)
                        .delay(Duration.ofMillis(300))
                        .retry(3, Duration.ofMillis(200));
        var name = effectFirst ? "effectFirst" : "delayed";
        var job = new Job(dataSource, name, step);
        try (var _ = job.start(single(name, 5000, 30_000))) {
            assertThat(job.terminal(10).status()).isEqualTo(RunStatus.SUCCEEDED);
        }
        var claims = job.engine.history(job.id).stream().filter(e -> e.event().equals("CLAIMED"));
        assertThat(claims)
                .hasSize(3)
                .allSatisfy(event -> {
                    var before = job.engine.at(job.id, event.revision() - 1);
                    assertThat(event.at()).isAfterOrEqualTo(before.steps().get("send").dueAt());
                });
        assertThat(job.step("send").output()).isEqualTo("delivered");
        assertThat(job.outcomes)
                .containsExactly(
                        name + ".send:failed", name + ".send:failed", name + ".send:succeeded");
    }

    @Test
    void revokedActionIsInterruptedAndReportedLostRatherThanFailed() throws Exception {
        var gate = new Gate(1);
        var step = Step.named("slow", gate).speculateAfter(Duration.ofMillis(100));
        var job = new Job(dataSource, "revoked", step);
        try (var _ = job.start(single("primary", 3000, 50));
                gate) {
            expect(gate.entered);
            var hedge =
                    await().atMost(10, SECONDS)
                            .until(
                                    () -> job.engine.claim("hedge", Duration.ofSeconds(10)),
                                    Optional::isPresent)
                            .orElseThrow();
            assertThat(hedge.speculative()).isTrue();
            assertThat(job.engine.complete(hedge, StepResult.complete("winner"))).isTrue();
            expect(gate.interrupted);
        }
        assertThat(job.outcomes).containsExactly("revoked.slow:lost");
        assertThat(job.step("slow").output()).isEqualTo("winner");
    }

    @Test
    void recoversFromAStoreOutageWithoutRestartingTheWorker() throws Exception {
        var gate = new Gate(1);
        Action send =
                ctx ->
                        ctx.attempt() == 1
                                ? gate.run(ctx)
                                : StepResult.complete("sent on " + ctx.attempt());
        try (var proxy = new ChaosProxy(jdbcUrl)) {
            var source = new PGSimpleDataSource();
            source.setURL(proxy.jdbcUrl());
            source.setUser(username);
            source.setPassword(password);
            var job =
                    new Job(source, "partition", Step.named("send", send).retry(2, Duration.ZERO));
            proxy.partition();
            try (var _ = job.start(single("partition", 1500, 100))) {
                try (gate) {
                    expect(job.unavailable);
                    proxy.heal();
                    expect(gate.entered);
                    proxy.partition();
                    expect(gate.interrupted);
                } finally {
                    proxy.heal();
                }
                assertThat(job.terminal(10).status()).isEqualTo(RunStatus.SUCCEEDED);
            }
            assertThat(job.outcomes)
                    .containsExactly("partition.send:lost", "partition.send:succeeded");
            assertThat(job.step("send").output()).isEqualTo("sent on 2");
        }
    }

    @Test
    void commitErrorsDoNotCauseAnUnfoundedFailureTransition() throws Exception {
        Action write =
                ctx ->
                        StepResult.complete("ok")
                                .withEffect(c -> {
                                    // Both statements succeed; only COMMIT discovers the violation.
                                    try (var sql = c.createStatement()) {
                                        sql.execute(
                                                "CREATE TEMP TABLE pending (id int UNIQUE DEFERRABLE INITIALLY DEFERRED) ON COMMIT DROP");
                                        sql.execute("INSERT INTO pending VALUES (1), (1)");
                                    }
                                });
        var job = new Job(dataSource, "commit", Step.named("write", write).retry(1, Duration.ZERO));
        try (var _ = job.start(WorkerConfig.defaults("commit"))) {
            expect(job.unavailable);
        }
        assertThat(job.outcomes).containsExactly("commit.write:lost");
        // Only reconciliation may resolve the uncertain lease.
        assertThat(job.step("write").status()).isEqualTo(StepStatus.RUNNING);
    }
}
