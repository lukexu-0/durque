package io.durque.it;

import static io.durque.Step.named;
import static io.durque.StepResult.complete;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.durque.Action;
import io.durque.IdempotencyConflictException;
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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class WorkflowIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofSeconds(30);

    private Durque engine(Workflow... workflows) {
        return new Durque(dataSource, List.of(workflows));
    }

    private static Step.Builder value(String name, String output) {
        return named(name, _ -> complete(output));
    }

    private static void expect(RunView run, StepStatus status, String... names) {
        for (String name : names) {
            assertThat(run.steps().get(name).status()).as(name).isEqualTo(status);
        }
    }

    private static Workflow fulfil(CountDownLatch shipping, CountDownLatch release) {
        Action select =
                ctx ->
                        ctx.input().isEmpty()
                                ? complete("parcel")
                                : StepResult.routed(ctx.input(), "parcel");
        Action ship = blocked(shipping, release, complete("tracking"));
        Action desk = ctx -> complete("desk-" + ctx.outputs().get("book"));
        Action pack =
                ctx -> {
                    if (ctx.input().equals("delivery")) {
                        awaitSignal(shipping);
                    }
                    return complete(ctx.outputs().get("select") + "-packed");
                };
        Action notify =
                ctx -> {
                    var outputs = ctx.outputs();
                    var destination =
                            outputs.getOrDefault("ship", outputs.getOrDefault("desk", "none"));
                    return complete(outputs.get("pack") + ":" + destination);
                };
        return Workflow.builder("fulfil", 1)
                .step(named("select", select))
                .step(named("ship", ship).when("select", "delivery"))
                .step(value("book", "B4").when("select", "pickup"))
                .step(named("desk", desk).after("book"))
                .step(named("pack", pack).after("select"))
                .step(named("notify", notify).after("ship", "desk", "pack"))
                .build();
    }

    @ParameterizedTest
    @CsvSource({"A, delivery, tracking", "B, pickup, desk-B4", "C, other, none", "D, '', none"})
    void joinWaitsForLiveBranchesAndIgnoresSkippedOnes(
            String key, String route, String destination) {
        var release = new CountDownLatch(1);
        var engine = engine(fulfil(new CountDownLatch(1), release));
        var id = engine.submit(new Submission("store", "fulfil", 1, key, route));
        boolean delivery = route.equals("delivery");
        try (var _ = start(engine)) {
            if (delivery) {
                try {
                    var partial =
                            await().until(
                                            () -> view(engine, id),
                                            run ->
                                                    run.steps().get("pack").status()
                                                            == StepStatus.SUCCEEDED);
                    expect(partial, StepStatus.RUNNING, "ship");
                    expect(partial, StepStatus.WAITING, "notify");
                    expect(partial, StepStatus.SKIPPED, "book", "desk");
                } finally {
                    release.countDown();
                }
            }
            var run = terminal(engine, id);
            assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
            expect(run, delivery ? StepStatus.SUCCEEDED : StepStatus.SKIPPED, "ship");
            expect(
                    run,
                    route.equals("pickup") ? StepStatus.SUCCEEDED : StepStatus.SKIPPED,
                    "book",
                    "desk");
            assertThat(run.steps().get("notify").output())
                    .isEqualTo("parcel-packed:" + destination);
        }
    }

    @Test
    void retryPublishesOnlyTheSuccessfulResultToDependants() {
        Action price =
                ctx -> {
                    if (ctx.attempt() == 1) {
                        throw new IllegalStateException("price service unavailable");
                    }
                    return complete("12.50");
                };
        Action display = ctx -> complete("USD " + ctx.outputs().get("price"));
        var quote =
                Workflow.builder("quote", 1)
                        .step(named("price", price).retry(2, Duration.ZERO))
                        .step(named("display", display).after("price"))
                        .build();
        var run = execute(quote, new Submission("shop", "quote", 1, "cart", "socks"));
        assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(run.steps().get("price").attempt()).isEqualTo(2);
        assertThat(run.steps().get("display").output()).isEqualTo("USD 12.50");
        assertThat(run.steps().get("display").attempt()).isEqualTo(1);
    }

    @Test
    void abandonedLeasesConsumeTheSameAttemptBudgetAcrossRestarts() {
        var workflow =
                Workflow.builder("importData", 1)
                        .step(value("read", "rows").retry(2, Duration.ZERO))
                        .step(value("store", "saved").after("read"))
                        .build();
        var first = engine(workflow);
        var id = first.submit(new Submission("warehouse", "importData", 1, "file", "inventory"));
        var lease = Duration.ofMillis(200);
        var abandoned = first.claim("crashed", lease).orElseThrow();
        var recovery = engine(workflow);
        await().until(() -> recovery.reconcile(10) == 1);
        expect(view(recovery, id), StepStatus.READY, "read");
        var last = recovery.claim("replacement", lease).orElseThrow();
        assertThat(last.attempt()).isEqualTo(2);
        assertThat(last.fence()).isGreaterThan(abandoned.fence());
        await().until(() -> recovery.reconcile(10) == 1);
        var run = view(recovery, id);
        assertThat(run.status()).isEqualTo(RunStatus.FAILED);
        expect(run, StepStatus.FAILED, "read");
        expect(run, StepStatus.CANCELLED, "store");
        assertThat(recovery.claim("extra", LEASE)).isEmpty();
    }

    private static Workflow booking(String name, Action refund, Action release) {
        Action issue =
                _ -> {
                    throw new IllegalStateException("ticket unavailable");
                };
        return Workflow.builder(name, 1)
                .step(value("reserve", "R7").compensate(release))
                .step(
                        value("charge", "TX9")
                                .after("reserve")
                                .compensate(refund)
                                .retry(2, Duration.ZERO))
                .step(named("issue", issue).after("charge").retry(1, Duration.ZERO))
                .build();
    }

    @ParameterizedTest
    @CsvSource({
        "0, booking, travel, direct, Paris",
        "1, booking, travel, trip, London",
        "2, refundOutage, airline, flight, Rome"
    })
    void sagaReleasesOnlyAfterRefundSucceeds(
            int failures, String name, String tenant, String key, String input) {
        var undo = new ConcurrentLinkedQueue<String>();
        Action refund =
                ctx -> {
                    undo.add("refund:" + ctx.outputs().get("charge") + ":" + ctx.attempt());
                    if (ctx.attempt() <= failures) {
                        throw new IllegalStateException(
                                failures == 2 ? "refund rejected" : "bank offline");
                    }
                    return complete("refunded");
                };
        Action release =
                ctx -> {
                    undo.add("release:" + ctx.outputs().get("reserve"));
                    return complete("released");
                };
        var request = new Submission(tenant, name, 1, key, input);
        var run = execute(booking(name, refund, release), request);
        int attempts = Math.min(failures + 1, 2);
        assertThat(run.steps().get("charge").attempt()).isEqualTo(attempts);
        expect(run, StepStatus.FAILED, "issue");
        for (int i = 1; i <= attempts; i++) {
            assertThat(undo.poll()).isEqualTo("refund:TX9:" + i);
        }
        if (failures < 2) {
            assertThat(run.status()).isEqualTo(RunStatus.COMPENSATED);
            expect(run, StepStatus.COMPENSATED, "charge", "reserve");
            assertThat(undo.poll()).isEqualTo("release:R7");
        } else {
            assertThat(run.status()).isEqualTo(RunStatus.COMPENSATION_FAILED);
            expect(run, StepStatus.COMPENSATION_FAILED, "charge");
            expect(run, StepStatus.SUCCEEDED, "reserve");
            assertThat(run.steps().get("charge").error()).contains("refund rejected");
        }
        assertThat(undo).isEmpty();
    }

    @Test
    void siblingFailureFencesAnAlreadyExecutingHandlerAndCancelsOutstandingWork() throws Exception {
        var started = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var applied = new AtomicBoolean();
        var result = complete("copied").withEffect(_ -> applied.set(true));
        var export =
                Workflow.builder("exportData", 1)
                        .step(named("copy", blocked(started, release, result)))
                        .step(value("check", "checked").retry(1, Duration.ZERO))
                        .step(value("audit", "logged").delay(Duration.ofHours(1)))
                        .step(value("publish", "published").after("copy", "check"))
                        .build();
        var engine = engine(export);
        var id = engine.submit(new Submission("archive", "exportData", 1, "backup", "events"));
        var first = engine.claim("node-a", LEASE).orElseThrow();
        var second = engine.claim("node-b", LEASE).orElseThrow();
        var leases = Map.of(first.step(), first, second.step(), second);
        var copy = leases.get("copy");
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var late = pool.submit(() -> engine.complete(copy, engine.invoke(copy)));
            try {
                awaitSignal(started);
                var failure = new IllegalStateException("invalid file");
                assertThat(engine.fail(leases.get("check"), failure)).isTrue();
                assertThat(engine.heartbeat(copy, LEASE)).isFalse();
                assertThatThrownBy(() -> engine.checkpoint(copy, "page 1", _ -> applied.set(true)))
                        .isInstanceOf(LostLeaseException.class);
            } finally {
                release.countDown();
            }
            assertThat(late.get(10, SECONDS)).isFalse();
        }
        assertThat(applied.get()).isFalse();
        var run = view(engine, id);
        assertThat(run.status()).isEqualTo(RunStatus.FAILED);
        expect(run, StepStatus.FAILED, "check");
        expect(run, StepStatus.CANCELLED, "copy", "audit", "publish");
        assertThat(run.steps().get("copy").output()).isNull();
    }

    @Test
    void rollingDeploymentPinsExistingRunsAndResolvesLatestOnlyOnFirstSubmission()
            throws Exception {
        var v1 = report(1, "legacy");
        var v2 = report(2, "current");
        var old = engine(v1);
        var request = new Submission("office", "report", 0, "original", "Q1");
        var original = old.submit(request);
        executeNext(old);
        var rolling = engine(v2, v1);
        var upgraded = engine(v2);
        var pinnedReplay = new Submission("office", "report", 1, "original", "Q1");
        var conflicts =
                List.of(
                        new Submission("office", "report", 2, "original", "Q1"),
                        new Submission("office", "report", 0, "original", "Q2"),
                        new Submission("office", "invoice", 0, "original", "Q1"));
        for (var deployment : List.of(old, rolling, upgraded)) {
            assertThat(deployment.submit(request)).isEqualTo(original);
            assertThat(deployment.submit(pinnedReplay)).isEqualTo(original);
            for (var conflict : conflicts) {
                assertThatThrownBy(() -> deployment.submit(conflict))
                        .isInstanceOf(IdempotencyConflictException.class);
            }
        }
        assertThat(upgraded.claim("new", LEASE)).isEmpty();
        var latest = rolling.submit(new Submission("office", "report", 0, "latest", "Q2"));
        executeNext(upgraded);
        executeNext(upgraded);
        assertReport(view(rolling, latest), 2, "current:Q2");
        executeNext(old);
        assertReport(view(rolling, original), 1, "legacy:Q1");
        var pinned = rolling.submit(new Submission("office", "report", 1, "pinned", "Q3"));
        executeNext(rolling);
        executeNext(rolling);
        assertReport(view(rolling, pinned), 1, "legacy:Q3");
        var missing = new Submission("office", "report", 3, "missing", "Q4");
        assertThatThrownBy(() -> rolling.submit(missing))
                .isInstanceOf(NoSuchElementException.class);
    }

    private static Workflow report(int version, String format) {
        Action send = ctx -> complete(format + ":" + ctx.outputs().get("render"));
        return Workflow.builder("report", version)
                .step(named("render", ctx -> complete(ctx.input())))
                .step(named("send", send).after("render"))
                .build();
    }

    private static void assertReport(RunView run, int version, String output) {
        assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(run.version()).isEqualTo(version);
        assertThat(run.steps().get("send").output()).isEqualTo(output);
    }

    private static Workflow invoice(String revision, String currency) {
        return Workflow.builder("invoice", 1)
                .revision(revision)
                .step(value("total", currency))
                .build();
    }

    @Test
    void aConflictingRevisionCannotClaimOrPublishUnderAnExistingVersion() throws Exception {
        var original = invoice("usd", "USD");
        var incompatible = invoice("eur", "EUR");
        assertThatThrownBy(() -> engine(original, incompatible))
                .isInstanceOf(IllegalArgumentException.class);
        var owner = engine(original);
        var id = owner.submit(new Submission("accounts", "invoice", 1, "bill", "10"));
        var other = engine(incompatible);
        assertThat(other.claim("incompatible", LEASE)).isEmpty();
        for (int version : List.of(0, 1)) {
            var replay = new Submission("accounts", "invoice", version, "bill", "10");
            var fresh = new Submission("accounts", "invoice", version, "another", "20");
            assertThat(other.submit(replay)).isEqualTo(id);
            assertThatThrownBy(() -> other.submit(fresh))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        var lease = owner.claim("executor", LEASE).orElseThrow();
        assertThatThrownBy(() -> other.invoke(lease)).isInstanceOf(LostLeaseException.class);
        assertThat(other.heartbeat(lease, LEASE)).isFalse();
        assertThat(other.complete(lease, complete("EUR"))).isFalse();
        assertThat(owner.complete(lease, owner.invoke(lease))).isTrue();
        assertThat(view(owner, id).steps().get("total").output()).isEqualTo("USD");
    }

    private static void executeNext(Durque engine) throws Exception {
        var claim = engine.claim("executor", LEASE).orElseThrow();
        assertThat(engine.complete(claim, engine.invoke(claim))).isTrue();
    }

    private RunView execute(Workflow workflow, Submission request) {
        var engine = engine(workflow);
        var id = engine.submit(request);
        try (var _ = start(engine)) {
            return terminal(engine, id);
        }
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

    private static Action blocked(
            CountDownLatch started, CountDownLatch release, StepResult result) {
        return _ -> {
            started.countDown();
            awaitSignal(release);
            return result;
        };
    }

    private static void awaitSignal(CountDownLatch signal)
            throws InterruptedException, TimeoutException {
        if (!signal.await(15, SECONDS)) {
            throw new TimeoutException("parallel handler did not reach its synchronization point");
        }
    }
}
