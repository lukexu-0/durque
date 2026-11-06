package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.durque.Action;
import io.durque.LostLeaseException;
import io.durque.RunStatus;
import io.durque.RunView;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class WorkflowIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofSeconds(30);

    @Test
    void joinWaitsForBothParallelResultsAndIgnoresTheSkippedBranch() {
        var shipping = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var workflow =
                Workflow.builder("fulfil", 1)
                        .step(Step.named("select", ctx -> StepResult.routed(ctx.input(), "parcel")))
                        .step(
                                Step.named(
                                                "ship",
                                                ctx -> {
                                                    shipping.countDown();
                                                    awaitSignal(release);
                                                    return StepResult.complete("tracking");
                                                })
                                        .when("select", "delivery"))
                        .step(
                                Step.named("book", ctx -> StepResult.complete("B4"))
                                        .when("select", "pickup"))
                        .step(
                                Step.named(
                                                "desk",
                                                ctx ->
                                                        StepResult.complete(
                                                                "desk-"
                                                                        + ctx.outputs()
                                                                                .get("book")))
                                        .after("book"))
                        .step(
                                Step.named(
                                                "pack",
                                                ctx -> {
                                                    if (ctx.input().equals("delivery")) {
                                                        awaitSignal(shipping);
                                                    }
                                                    return StepResult.complete(
                                                            ctx.outputs().get("select")
                                                                    + "-packed");
                                                })
                                        .after("select"))
                        .step(
                                Step.named(
                                                "notify",
                                                ctx ->
                                                        StepResult.complete(
                                                                ctx.outputs().get("pack")
                                                                        + ":"
                                                                        + ctx.outputs()
                                                                                .getOrDefault(
                                                                                        "ship",
                                                                                        ctx.outputs()
                                                                                                .get(
                                                                                                        "desk"))))
                                        .after("ship", "desk", "pack"))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var delivery = engine.submit(new Submission("store", "fulfil", 1, "A", "delivery"));
        try (var _ = start(engine)) {
            try {
                var partial =
                        await().until(
                                        () -> view(engine, delivery),
                                        run ->
                                                run.steps().get("pack").status()
                                                        == StepStatus.SUCCEEDED);
                assertThat(partial.steps().get("ship").status()).isEqualTo(StepStatus.RUNNING);
                assertThat(partial.steps().get("notify").status()).isEqualTo(StepStatus.WAITING);
                assertThat(partial.steps().get("book").status()).isEqualTo(StepStatus.SKIPPED);
                assertThat(partial.steps().get("desk").status()).isEqualTo(StepStatus.SKIPPED);
            } finally {
                release.countDown();
            }
            var shipped = terminal(engine, delivery);
            assertThat(shipped.status()).isEqualTo(RunStatus.SUCCEEDED);
            assertThat(shipped.steps().get("notify").output()).isEqualTo("parcel-packed:tracking");

            var pickup = engine.submit(new Submission("store", "fulfil", 1, "B", "pickup"));
            var collected = terminal(engine, pickup);
            assertThat(collected.status()).isEqualTo(RunStatus.SUCCEEDED);
            assertThat(collected.steps().get("ship").status()).isEqualTo(StepStatus.SKIPPED);
            assertThat(collected.steps().get("notify").output()).isEqualTo("parcel-packed:desk-B4");
        }
    }

    @Test
    void retryPublishesOnlyTheSuccessfulResultToDependants() {
        var workflow =
                Workflow.builder("quote", 1)
                        .step(
                                Step.named(
                                                "price",
                                                ctx -> {
                                                    if (ctx.attempt() == 1) {
                                                        throw new IllegalStateException(
                                                                "price service unavailable");
                                                    }
                                                    return StepResult.complete("12.50");
                                                })
                                        .retry(2, Duration.ZERO))
                        .step(
                                Step.named(
                                                "display",
                                                ctx ->
                                                        StepResult.complete(
                                                                "USD "
                                                                        + ctx.outputs()
                                                                                .get("price")))
                                        .after("price"))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("shop", "quote", 1, "cart", "socks"));
        try (var _ = start(engine)) {
            var run = terminal(engine, id);
            assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
            assertThat(run.steps().get("price").attempt()).isEqualTo(2);
            assertThat(run.steps().get("display").output()).isEqualTo("USD 12.50");
            assertThat(run.steps().get("display").attempt()).isEqualTo(1);
        }
    }

    @Test
    void abandonedLeasesConsumeTheSameAttemptBudgetAcrossRestarts() {
        var workflow =
                Workflow.builder("importData", 1)
                        .step(
                                Step.named("read", ctx -> StepResult.complete("rows"))
                                        .retry(2, Duration.ZERO))
                        .step(
                                Step.named("store", ctx -> StepResult.complete("saved"))
                                        .after("read"))
                        .build();
        var first = new Durque(dataSource, List.of(workflow));
        var id = first.submit(new Submission("warehouse", "importData", 1, "file", "inventory"));
        var lease = Duration.ofMillis(200);
        var abandoned = first.claim("crashed", lease).orElseThrow();
        var recovery = new Durque(dataSource, List.of(workflow));
        await().until(() -> {
            recovery.reconcile(10);
            return view(recovery, id).steps().get("read").status() == StepStatus.READY;
        });
        var last = recovery.claim("replacement", lease).orElseThrow();
        assertThat(last.attempt()).isEqualTo(2);
        assertThat(last.fence()).isGreaterThan(abandoned.fence());
        var run =
                await().until(
                                () -> {
                                    recovery.reconcile(10);
                                    return view(recovery, id);
                                },
                                snapshot -> snapshot.status().terminal());
        assertThat(run.status()).isEqualTo(RunStatus.FAILED);
        assertThat(run.steps().get("read").status()).isEqualTo(StepStatus.FAILED);
        assertThat(run.steps().get("store").status()).isEqualTo(StepStatus.CANCELLED);
        assertThat(recovery.claim("extra", LEASE)).isEmpty();
    }

    @Test
    void sagaRetriesRefundBeforeReleasingItsPrerequisite() {
        var undo = new ConcurrentLinkedQueue<String>();
        var workflow =
                booking(
                        "booking",
                        ctx -> {
                            undo.add("refund:" + ctx.outputs().get("charge") + ":" + ctx.attempt());
                            if (ctx.attempt() == 1) {
                                throw new IllegalStateException("bank offline");
                            }
                            return StepResult.complete("refunded");
                        },
                        ctx -> {
                            undo.add("release:" + ctx.outputs().get("reserve"));
                            return StepResult.complete("released");
                        });
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("travel", "booking", 1, "trip", "London"));
        try (var _ = start(engine)) {
            var run = terminal(engine, id);
            assertThat(run.status()).isEqualTo(RunStatus.COMPENSATED);
            assertThat(undo).containsExactly("refund:TX9:1", "refund:TX9:2", "release:R7");
            assertThat(run.steps().get("charge").status()).isEqualTo(StepStatus.COMPENSATED);
            assertThat(run.steps().get("reserve").status()).isEqualTo(StepStatus.COMPENSATED);
            assertThat(run.steps().get("issue").status()).isEqualTo(StepStatus.FAILED);
        }
    }

    @Test
    void exhaustedRefundStopsTheSagaWithoutReleasingTheReservation() {
        var releases = new AtomicBoolean();
        var workflow =
                booking(
                        "refundOutage",
                        ctx -> {
                            throw new IllegalStateException("refund rejected");
                        },
                        ctx -> {
                            releases.set(true);
                            return StepResult.complete("released");
                        });
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("airline", "refundOutage", 1, "flight", "Rome"));
        try (var _ = start(engine)) {
            var run = terminal(engine, id);
            assertThat(run.status()).isEqualTo(RunStatus.COMPENSATION_FAILED);
            assertThat(run.steps().get("charge").status())
                    .isEqualTo(StepStatus.COMPENSATION_FAILED);
            assertThat(run.steps().get("charge").attempt()).isEqualTo(2);
            assertThat(run.steps().get("reserve").status()).isEqualTo(StepStatus.SUCCEEDED);
            assertThat(releases.get()).isFalse();
        }
    }

    private static Workflow booking(String name, Action refund, Action release) {
        return Workflow.builder(name, 1)
                .step(Step.named("reserve", ctx -> StepResult.complete("R7")).compensate(release))
                .step(
                        Step.named("charge", ctx -> StepResult.complete("TX9"))
                                .after("reserve")
                                .compensate(refund)
                                .retry(2, Duration.ZERO))
                .step(
                        Step.named(
                                        "issue",
                                        ctx -> {
                                            throw new IllegalStateException("ticket unavailable");
                                        })
                                .after("charge")
                                .retry(1, Duration.ZERO))
                .build();
    }

    @Test
    void siblingFailureFencesAnAlreadyExecutingHandlerAndCancelsOutstandingWork() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var applied = new AtomicBoolean();
        var workflow =
                Workflow.builder("exportData", 1)
                        .step(
                                Step.named(
                                        "copy",
                                        ctx -> {
                                            started.countDown();
                                            awaitSignal(release);
                                            return StepResult.complete("copied")
                                                    .withEffect(connection -> applied.set(true));
                                        }))
                        .step(
                                Step.named("check", ctx -> StepResult.complete("checked"))
                                        .retry(1, Duration.ZERO))
                        .step(
                                Step.named("audit", ctx -> StepResult.complete("logged"))
                                        .delay(Duration.ofHours(1)))
                        .step(
                                Step.named("publish", ctx -> StepResult.complete("published"))
                                        .after("copy", "check"))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("archive", "exportData", 1, "backup", "events"));
        var first = engine.claim("node-a", LEASE).orElseThrow();
        var second = engine.claim("node-b", LEASE).orElseThrow();
        var leases = Map.of(first.step(), first, second.step(), second);
        var copy = leases.get("copy");
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var late = pool.submit(() -> engine.complete(copy, engine.invoke(copy)));
            try {
                awaitSignal(started);
                assertThat(
                                engine.fail(
                                        leases.get("check"),
                                        new IllegalStateException("invalid file")))
                        .isTrue();
                assertThat(engine.heartbeat(copy, LEASE)).isFalse();
                assertThatThrownBy(() ->
                                engine.checkpoint(copy, "page 1", connection -> applied.set(true)))
                        .isInstanceOf(LostLeaseException.class);
            } finally {
                release.countDown();
            }
            assertThat(late.get(10, SECONDS)).isFalse();
        }
        assertThat(applied.get()).isFalse();
        var run = view(engine, id);
        assertThat(run.status()).isEqualTo(RunStatus.FAILED);
        assertThat(run.steps().get("check").status()).isEqualTo(StepStatus.FAILED);
        for (String name : List.of("copy", "audit", "publish")) {
            assertThat(run.steps().get(name).status()).as(name).isEqualTo(StepStatus.CANCELLED);
        }
        assertThat(run.steps().get("copy").output()).isNull();
    }

    @Test
    void rollingDeploymentPinsExistingRunsAndResolvesLatestOnlyOnFirstSubmission()
            throws Exception {
        var v1 = report(1, "legacy");
        var v2 = report(2, "current");
        var old = new Durque(dataSource, List.of(v1));
        var request = new Submission("office", "report", 0, "original", "Q1");
        var original = old.submit(request);
        executeNext(old);

        var rolling = new Durque(dataSource, List.of(v2, v1));
        var upgraded = new Durque(dataSource, List.of(v2));
        assertThat(rolling.submit(request)).isEqualTo(original);
        assertThat(upgraded.claim("new", LEASE)).isEmpty();
        var latest = rolling.submit(new Submission("office", "report", 0, "latest", "Q2"));
        executeNext(upgraded);
        executeNext(upgraded);
        assertThat(view(rolling, latest).version()).isEqualTo(2);
        assertThat(view(rolling, latest).steps().get("send").output()).isEqualTo("current:Q2");
        executeNext(old);
        assertThat(view(rolling, original).version()).isEqualTo(1);
        assertThat(view(rolling, original).steps().get("send").output()).isEqualTo("legacy:Q1");

        var pinned = rolling.submit(new Submission("office", "report", 1, "pinned", "Q3"));
        executeNext(rolling);
        executeNext(rolling);
        assertThat(view(rolling, pinned).steps().get("send").output()).isEqualTo("legacy:Q3");
        assertThatThrownBy(() ->
                        rolling.submit(new Submission("office", "report", 3, "missing", "Q4")))
                .isInstanceOf(NoSuchElementException.class);
    }

    private static Workflow report(int version, String format) {
        return Workflow.builder("report", version)
                .step(Step.named("render", ctx -> StepResult.complete(ctx.input())))
                .step(
                        Step.named(
                                        "send",
                                        ctx ->
                                                StepResult.complete(
                                                        format + ":" + ctx.outputs().get("render")))
                                .after("render"))
                .build();
    }

    @Test
    void aConflictingRevisionCannotClaimOrPublishUnderAnExistingVersion() throws Exception {
        var original =
                Workflow.builder("invoice", 1)
                        .revision("usd")
                        .step(Step.named("total", ctx -> StepResult.complete("USD")))
                        .build();
        var incompatible =
                Workflow.builder("invoice", 1)
                        .revision("eur")
                        .step(Step.named("total", ctx -> StepResult.complete("EUR")))
                        .build();
        assertThatThrownBy(() -> new Durque(dataSource, List.of(original, incompatible)))
                .isInstanceOf(IllegalArgumentException.class);
        var owner = new Durque(dataSource, List.of(original));
        var id = owner.submit(new Submission("accounts", "invoice", 1, "bill", "10"));
        var other = new Durque(dataSource, List.of(incompatible));
        assertThat(other.claim("incompatible", LEASE)).isEmpty();
        assertThatThrownBy(() ->
                        other.submit(new Submission("accounts", "invoice", 1, "another", "20")))
                .isInstanceOf(IllegalArgumentException.class);
        executeNext(owner);
        assertThat(view(owner, id).steps().get("total").output()).isEqualTo("USD");
    }

    private static void executeNext(Durque engine) throws Exception {
        Lease claim = engine.claim("executor", LEASE).orElseThrow();
        assertThat(engine.complete(claim, engine.invoke(claim))).isTrue();
    }

    private static Worker start(Durque engine) {
        return engine.start(
                new WorkerConfig(
                        "workflow-it", 2, 2, LEASE, Duration.ofMillis(10), Duration.ofSeconds(1)));
    }

    private static RunView terminal(Durque engine, UUID id) {
        return await().until(() -> view(engine, id), run -> run.status().terminal());
    }

    private static RunView view(Durque engine, UUID id) {
        return engine.find(id).orElseThrow();
    }

    private static void awaitSignal(CountDownLatch signal)
            throws InterruptedException, TimeoutException {
        if (!signal.await(15, SECONDS)) {
            throw new TimeoutException("parallel handler did not reach its synchronization point");
        }
    }
}
