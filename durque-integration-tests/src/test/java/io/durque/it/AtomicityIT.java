package io.durque.it;

import static io.durque.it.HistoryIT.LEASE;
import static io.durque.it.HistoryIT.conflict;
import static io.durque.it.HistoryIT.paid;
import static io.durque.it.HistoryIT.write;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import io.durque.Action;
import io.durque.EffectException;
import io.durque.IdempotencyConflictException;
import io.durque.LostLeaseException;
import io.durque.RunStatus;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.it.HistoryIT.Fixture;
import io.durque.postgres.Durque;
import java.sql.SQLException;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class AtomicityIT extends PostgresIT {
    private static final Submission ORDER =
            new Submission("sales", "invoice", 0, "order", "USD 10");
    private Fixture db;
    private Durque engine;
    private Durque peer;

    @BeforeAll
    void open() {
        var post =
                Step.named(
                        "post",
                        ctx -> paid(ctx, "fence-" + ctx.fence(), Long.toString(ctx.fence())));
        var hedge = post.speculateAfter(Duration.ofMillis(1)).retry(1, Duration.ZERO);
        var flows =
                List.of(
                        invoice("invoice", 1),
                        retry("read", ctx -> StepResult.complete(ctx.checkpoint())),
                        retry("pay", AtomicityIT::pay),
                        retry("renew", ctx -> paid(ctx, "current", "30")),
                        Workflow.builder("hedge", 1).step(hedge).build());
        db = new Fixture(dataSource, flows);
        engine = db.engine;
        peer = new Durque(dataSource, flows);
    }

    @BeforeEach
    void reset() {
        db.reset();
    }

    private static Workflow invoice(String name, int version) {
        var post = Step.named("post", ctx -> StepResult.complete(ctx.input()));
        return Workflow.builder(name, version).step(post).build();
    }

    private static Workflow retry(String name, Action action) {
        var post = Step.named("post", action).retry(2, Duration.ZERO);
        return Workflow.builder(name, 1).step(post).build();
    }

    private UUID submit(String workflow) {
        return engine.submit(new Submission("sales", workflow, 1, "batch", ""));
    }

    static Stream<List<String>> redeliveries() {
        var tokens = List.of("10", "20", "30");
        return tokens.stream().flatMap(a -> tokens.stream().map(b -> List.of(a, b)));
    }

    @ParameterizedTest
    @MethodSource("redeliveries")
    void onlyFirstDeliveriesAdvanceProgressOrWrite(List<String> retry) throws Exception {
        var id = submit("read");
        var first = db.claim();
        var seen = new LinkedHashSet<>(List.of("10", "20"));
        for (var token : seen) {
            engine.checkpoint(first, token, write(id, token));
        }
        assertThat(engine.fail(first, new IllegalStateException("lost acknowledgement"))).isTrue();
        var next = peer.claim("replacement", LEASE).orElseThrow();
        for (var token : retry) {
            var before = db.view(id);
            peer.checkpoint(next, token, write(id, token));
            var after = db.view(id);
            if (!seen.add(token)) {
                assertThat(after).isEqualTo(before);
            }
            assertThat(after.steps().get("post").checkpoint()).isEqualTo(seen.getLast());
        }
        db.finish(next);
        db.succeeded(id, "post", seen.getLast(), List.copyOf(seen));
    }

    @ParameterizedTest
    @ValueSource(strings = {"first", "second"})
    void concurrentPureReceiptsAreIdempotentAcrossForks(String later) throws Exception {
        var id = submit("read");
        var lease = db.claim();
        race(
                () -> {
                    engine.checkpoint(lease, "first", SqlEffect.NONE);
                    return "first";
                },
                () -> {
                    peer.checkpoint(lease, later, SqlEffect.NONE);
                    return later;
                });
        var saved = db.view(id);
        assertThat(saved.revision()).isEqualTo(later.equals("first") ? 3 : 4);
        var earliest = engine.at(id, 3).steps().get("post").checkpoint();
        engine.checkpoint(lease, earliest, SqlEffect.NONE);
        assertThat(db.view(id)).isEqualTo(saved);
        var child = engine.fork(id, 3, "replay");
        db.finish(lease);
        var branch = db.claim();
        assertThat(branch.runId()).isEqualTo(child);
        engine.checkpoint(branch, earliest, write(child, "duplicated"));
        engine.checkpoint(
                branch, earliest.equals("first") ? "second" : "first", write(child, "new"));
        assertThat(db.entries(child)).containsExactly("new");
    }

    private static StepResult pay(StepContext ctx) throws SQLException {
        boolean save = !ctx.input().equals("complete");
        String amount = save ? "20" : "50";
        if (ctx.attempt() == 1) {
            var rejected = write(ctx.runId(), amount, "invalid");
            if (!save) {
                return StepResult.complete("paid").withEffect(rejected);
            }
            ctx.save("page-1", write(ctx.runId(), "10"));
            ctx.save("page-2", rejected);
        }
        String output = save ? "resumed after " + ctx.checkpoint() : "paid";
        if (ctx.input().equals("resend")) {
            ctx.save("page-2", write(ctx.runId(), amount));
            return StepResult.complete(output);
        }
        return paid(ctx, output, amount);
    }

    @ParameterizedTest
    @ValueSource(strings = {"save", "resend", "complete"})
    void rejectedSqlRollsBackOnlyItsOwnBoundaryAndLeavesARetry(String mode) throws Exception {
        var id = engine.submit(new Submission("sales", "pay", 1, "cash", mode));
        var first = db.claim();
        boolean save = !mode.equals("complete");
        var before = db.view(id);
        Throwable failure;
        if (save) {
            failure = catchThrowable(() -> engine.invoke(first));
            var saved = db.view(id);
            assertThat(saved.steps().get("post").checkpoint()).isEqualTo("page-1");
            assertThat(saved.revision()).isEqualTo(before.revision() + 1);
        } else {
            var result = engine.invoke(first);
            failure = catchThrowable(() -> engine.complete(first, result));
            assertThat(db.view(id)).isEqualTo(before);
        }
        assertThat(failure)
                .isInstanceOf(EffectException.class)
                .hasRootCauseInstanceOf(SQLException.class);
        assertThat(db.entries(id)).isEqualTo(save ? List.of("10") : List.of());
        assertThat(engine.fail(first, failure)).isTrue();
        var next = db.claim();
        assertThat(next.attempt()).isEqualTo(2);
        db.finish(next);
        String output = save ? "resumed after page-1" : "paid";
        db.succeeded(id, "post", output, save ? List.of("10", "20") : List.of("50"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void callerPublishesBusinessDataAndSubmissionTogether(int rollbacks) throws SQLException {
        var account = UUID.randomUUID();
        try (var c = dataSource.getConnection()) {
            assertThatThrownBy(() -> engine.submit(c, ORDER))
                    .isInstanceOf(IllegalArgumentException.class);
            c.setAutoCommit(false);
            for (int i = 0; i <= rollbacks; i++) {
                String amount = String.valueOf(10 * (i + 1));
                write(account, amount).apply(c);
                var id = engine.submit(c, ORDER);
                assertThat(engine.find(id)).isEmpty();
                assertThat(db.entries(account)).isEmpty();
                if (i < rollbacks) {
                    c.rollback();
                    assertThat(engine.find(id)).isEmpty();
                    assertThat(db.entries(account)).isEmpty();
                } else {
                    c.commit();
                    assertThat(db.view(id).input()).isEqualTo(ORDER.input());
                    assertThat(db.entries(account)).containsExactly(amount);
                    assertThat(engine.submit(ORDER)).isEqualTo(id);
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void forkCanReferenceLockedParentBeforeEffectSubmitsTheSameKey(boolean checkpoint) {
        var id = engine.submit(ORDER);
        var parent = db.claim();
        long revision = db.view(id).revision();
        var child = new Submission("sales", "invoice", 1, "child", ORDER.input());
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            SqlEffect effect =
                    c -> {
                        var fork =
                                CompletableFuture.supplyAsync(
                                        () -> peer.fork(id, revision, child.key()), pool);
                        // The fork either commits or holds the unique key while waiting for its FK.
                        // FOR UPDATE instead of NO KEY UPDATE would close a cycle at submit below.
                        try (var sql = c.createStatement()) {
                            sql.execute("set local lock_timeout = '5s'");
                            String blocked =
                                    "select from pg_locks where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))";
                            await().pollInSameThread()
                                    .atMost(5, SECONDS)
                                    .until(() -> {
                                        if (fork.isDone()) {
                                            return true;
                                        }
                                        try (var rows = sql.executeQuery(blocked)) {
                                            return rows.next();
                                        }
                                    });
                        }
                        var failure = catchThrowable(() -> engine.submit(c, child));
                        var branch = db.view(fork.orTimeout(5, SECONDS).join());
                        assertThat(failure).isInstanceOf(IdempotencyConflictException.class);
                        assertThat(branch.parentId()).isEqualTo(id);
                        assertThat(branch.parentRevision()).isEqualTo(revision);
                        write(id, "posted").apply(c);
                    };
            if (checkpoint) {
                engine.checkpoint(parent, "saved", effect);
            } else {
                var result = StepResult.complete("done").withEffect(effect);
                assertThat(engine.complete(parent, result)).isTrue();
            }
        }
        assertThat(db.entries(id)).containsExactly("posted");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void oneInputAndVersionWinConcurrentRequestsAndSurviveUpgrade(boolean clash) throws Exception {
        var right = clash ? new Submission("sales", "invoice", 1, "order", "USD 11") : ORDER;
        var outcomes = race(() -> attempt(engine, ORDER), () -> attempt(peer, right));
        var winner = outcomes.getFirst().isPresent() ? ORDER : right;
        var id = outcomes.getFirst().or(outcomes::getLast).orElseThrow();
        var won = Optional.of(id);
        assertThat(outcomes).containsExactlyInAnyOrder(won, clash ? Optional.empty() : won);
        assertThat(db.view(id).input()).isEqualTo(winner.input());
        assertThat(engine.submit(winner)).isEqualTo(id);
        var lease = db.claim();
        assertThat(lease.runId()).isEqualTo(id);
        assertThat(lease.version()).isOne();
        db.finish(lease);
        assertThat(peer.claim("duplicate", LEASE)).isEmpty();
        var flows = List.of(invoice("invoice", 1), invoice("invoice", 2), invoice("refund", 1));
        var upgraded = new Durque(dataSource, flows);
        assertThat(upgraded.submit(winner)).isEqualTo(id);
        String input = winner.input();
        conflict(
                () -> upgraded.submit(new Submission("sales", "invoice", 0, "order", input + "!")));
        conflict(() -> upgraded.submit(new Submission("sales", "invoice", 2, "order", input)));
        conflict(() -> upgraded.submit(new Submission("sales", "refund", 1, "order", input)));
        assertThat(upgraded.find(id).orElseThrow().status()).isEqualTo(RunStatus.SUCCEEDED);
        var other = upgraded.submit(new Submission("wholesale", "invoice", 0, "order", input));
        assertThat(other).isNotEqualTo(id);
        assertThat(db.view(other).version()).isEqualTo(2);
    }

    private static Optional<UUID> attempt(Durque engine, Submission request) {
        try {
            return Optional.of(engine.submit(request));
        } catch (IdempotencyConflictException conflict) {
            return Optional.empty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"worker", "replacement"})
    void expiredFenceCannotActEvenWithAReusedWorkerName(String worker) throws Exception {
        var id = submit("renew");
        var expired = engine.claim("worker", Duration.ofMillis(1)).orElseThrow();
        await().atMost(5, SECONDS).until(() -> engine.reconcile(1) == 1);
        var current = engine.claim(worker, LEASE).orElseThrow();
        assertThat(current.fence()).isNotEqualTo(expired.fence());
        assertThat(current.attempt()).isEqualTo(2);
        var before = db.view(id);
        assertThat(engine.heartbeat(expired, LEASE)).isFalse();
        assertThatThrownBy(() -> engine.checkpoint(expired, "old", write(id, "1")))
                .isInstanceOf(LostLeaseException.class);
        var stale = StepResult.complete("stale").withEffect(write(id, "2"));
        assertThat(engine.complete(expired, stale)).isFalse();
        assertThat(engine.fail(expired, new IllegalStateException("late"))).isFalse();
        assertThat(db.view(id)).isEqualTo(before);
        db.finish(current);
        db.succeeded(id, "post", "current", List.of("30"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void onlyTheWinningSiblingPublishesEvenAfterPrimaryFailure(boolean failFirst) throws Exception {
        var id = submit("hedge");
        var primary = db.claim();
        assertThatThrownBy(() -> engine.checkpoint(primary, "partial", write(id, "5")))
                .isInstanceOf(IllegalStateException.class);
        var hedge =
                await().atMost(5, SECONDS)
                        .until(() -> peer.claim("hedge", LEASE), Optional::isPresent)
                        .orElseThrow();
        assertThat(hedge.speculative()).isTrue();
        assertThat(hedge.fence()).isNotEqualTo(primary.fence());
        assertThat(hedge.attempt()).isEqualTo(primary.attempt());
        assertThat(engine.claim("third", LEASE)).isEmpty();
        var left = engine.invoke(primary);
        var right = peer.invoke(hedge);
        assertThat(db.entries(id)).isEmpty();
        if (failFirst) {
            assertThat(engine.fail(primary, new IllegalStateException("lost upstream"))).isTrue();
            assertThat(db.view(id).steps().get("post").status()).isEqualTo(StepStatus.RUNNING);
            assertThat(engine.claim("third", LEASE)).isEmpty();
        }
        var commits = race(() -> engine.complete(primary, left), () -> peer.complete(hedge, right));
        assertThat(commits).containsExactlyInAnyOrder(true, false);
        long winner = commits.getFirst() ? primary.fence() : hedge.fence();
        if (failFirst) {
            assertThat(winner).isEqualTo(hedge.fence());
        }
        assertThat(engine.complete(primary, left)).isFalse();
        assertThat(peer.complete(hedge, right)).isFalse();
        db.succeeded(id, "post", "fence-" + winner, List.of(Long.toString(winner)));
    }

    private static <T> List<T> race(Callable<T> left, Callable<T> right) throws Exception {
        var start = new CyclicBarrier(2);
        try (var threads = Executors.newVirtualThreadPerTaskExecutor()) {
            var first =
                    threads.submit(() -> {
                        start.await(5, SECONDS);
                        return left.call();
                    });
            start.await(5, SECONDS);
            var second = right.call();
            return List.of(first.get(15, SECONDS), second);
        }
    }
}
