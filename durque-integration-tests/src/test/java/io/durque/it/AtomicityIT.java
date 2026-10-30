package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.awaitility.Awaitility.await;

import io.durque.DurqueException;
import io.durque.EffectException;
import io.durque.IdempotencyConflictException;
import io.durque.LostLeaseException;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class AtomicityIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofSeconds(30);

    @BeforeAll
    void createLedger() throws SQLException {
        // Deliberately no uniqueness constraint: the ledger must expose duplicate effects.
        try (var connection = dataSource.getConnection();
                var sql = connection.createStatement()) {
            sql.execute(
                    "create table public.credits (account uuid not null, amount bigint not null check (amount > 0))");
        }
    }

    @Test
    void redeliveredCheckpointsCannotDoubleWriteOrRewindProgressOnRetry() throws Exception {
        var workflow =
                Workflow.builder("pageReader", 1)
                        .step(
                                Step.named("read", ctx -> StepResult.complete(ctx.checkpoint()))
                                        .retry(2, Duration.ZERO))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("billing", "pageReader", 1, "batch", ""));
        var lease = engine.claim("one", LEASE).orElseThrow();
        engine.checkpoint(lease, "first", c -> credit(c, id, 10));
        engine.checkpoint(lease, "second", c -> credit(c, id, 20));
        engine.fail(lease, new IllegalStateException("lost acknowledgement"));
        var retry = engine.claim("two", LEASE).orElseThrow();
        engine.checkpoint(retry, "first", c -> credit(c, id, 10));
        engine.checkpoint(retry, "second", c -> credit(c, id, 20));
        assertThat(engine.complete(retry, engine.invoke(retry))).isTrue();
        assertThat(engine.find(id).orElseThrow().steps().get("read").output()).isEqualTo("second");
        assertThat(credits(id)).containsExactly(10L, 20L);
    }

    @Test
    void concurrentSubmissionsShareOneRunAndLatestRetriesKeepTheirOriginalVersion()
            throws Exception {
        var v1 = recordWorkflow("invoice", 1);
        var first = new Durque(dataSource, List.of(v1));
        var second = new Durque(dataSource, List.of(v1));
        var request = new Submission("sales", "invoice", 0, "order-1", "USD 10");

        var ids = race(() -> first.submit(request), () -> second.submit(request));
        var id = ids.getFirst();
        assertThat(ids.getLast()).isEqualTo(id);
        var work = first.claim("billing", LEASE).orElseThrow();
        assertThat(work.runId()).isEqualTo(id);
        assertThat(work.version()).isEqualTo(1);
        assertThat(first.complete(work, first.invoke(work))).isTrue();
        assertThat(second.claim("duplicate", LEASE)).isEmpty();

        var upgraded =
                new Durque(
                        dataSource,
                        List.of(v1, recordWorkflow("invoice", 2), recordWorkflow("refund", 1)));
        assertThat(upgraded.submit(request)).isEqualTo(id);
        assertThatThrownBy(() ->
                        upgraded.submit(new Submission("sales", "invoice", 0, "order-1", "USD 11")))
                .isInstanceOf(IdempotencyConflictException.class);
        assertThatThrownBy(() ->
                        upgraded.submit(new Submission("sales", "invoice", 2, "order-1", "USD 10")))
                .isInstanceOf(IdempotencyConflictException.class);
        assertThatThrownBy(() ->
                        upgraded.submit(new Submission("sales", "refund", 1, "order-1", "USD 10")))
                .isInstanceOf(IdempotencyConflictException.class);
        assertThat(upgraded.find(id).orElseThrow().status()).isEqualTo(RunStatus.SUCCEEDED);

        var other = upgraded.submit(new Submission("wholesale", "invoice", 0, "order-1", "USD 10"));
        assertThat(other).isNotEqualTo(id);
        assertThat(upgraded.find(other).orElseThrow().version()).isEqualTo(2);
    }

    @Test
    void conflictingConcurrentRequestsCannotOverwriteTheSuccessfulInput() throws Exception {
        var engine = new Durque(dataSource, List.of(recordWorkflow("shipment", 1)));
        var east = new Submission("shipping", "shipment", 1, "parcel-7", "east");
        var west = new Submission("shipping", "shipment", 1, "parcel-7", "west");
        var outcomes =
                race(
                        () -> submitUnlessConflict(engine, east),
                        () -> submitUnlessConflict(engine, west));

        assertThat(outcomes).filteredOn(Optional::isPresent).hasSize(1);
        var winner = outcomes.getFirst().isPresent() ? east : west;
        var id = outcomes.getFirst().or(outcomes::getLast).orElseThrow();
        assertThat(engine.find(id).orElseThrow().input()).isEqualTo(winner.input());
        assertThat(engine.submit(winner)).isEqualTo(id);
        var lease = engine.claim("carrier", LEASE).orElseThrow();
        assertThat(lease.runId()).isEqualTo(id);
        assertThat(engine.complete(lease, engine.invoke(lease))).isTrue();
        assertThat(engine.claim("carrier", LEASE)).isEmpty();
    }

    @Test
    void callerControlsVisibilityAndRollbackOfBusinessDataAndSubmissionTogether()
            throws SQLException {
        var engine = new Durque(dataSource, List.of(recordWorkflow("statement", 1)));
        var request = new Submission("accounting", "statement", 1, "period-7", "July");
        var account = UUID.randomUUID();
        try (var connection = dataSource.getConnection()) {
            assertThatThrownBy(() -> engine.submit(connection, request))
                    .isInstanceOf(IllegalArgumentException.class);
            connection.setAutoCommit(false);
            credit(connection, account, 10);
            var abandoned = engine.submit(connection, request);
            assertThat(engine.find(abandoned)).isEmpty();
            assertThat(credits(account)).isEmpty();
            connection.rollback();
            assertThat(engine.find(abandoned)).isEmpty();
            assertThat(credits(account)).isEmpty();

            credit(connection, account, 20);
            var committed = engine.submit(connection, request);
            assertThat(engine.find(committed)).isEmpty();
            assertThat(credits(account)).isEmpty();
            connection.commit();
            assertThat(engine.find(committed).orElseThrow().input()).isEqualTo("July");
            assertThat(credits(account)).containsExactly(20L);
            assertThat(engine.submit(request)).isEqualTo(committed);
        }
    }

    @Test
    void retrySeesOnlyTheCheckpointWhoseBusinessWritesCommitted() throws Exception {
        var workflow =
                Workflow.builder("importPages", 1)
                        .step(
                                Step.named(
                                                "import",
                                                context -> {
                                                    if (context.attempt() == 1) {
                                                        context.save(
                                                                "page-1",
                                                                sql ->
                                                                        credit(
                                                                                sql,
                                                                                context.runId(),
                                                                                10));
                                                        context.save(
                                                                "page-2",
                                                                sql -> {
                                                                    credit(
                                                                            sql,
                                                                            context.runId(),
                                                                            20);
                                                                    credit(
                                                                            sql,
                                                                            context.runId(),
                                                                            -1);
                                                                });
                                                    }
                                                    return StepResult.complete(
                                                                    "resumed after "
                                                                            + context.checkpoint())
                                                            .withEffect(sql ->
                                                                    credit(
                                                                            sql,
                                                                            context.runId(),
                                                                            20));
                                                })
                                        .retry(2, Duration.ZERO))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id =
                engine.submit(
                        new Submission("imports", "importPages", 1, "file-1", "accounts.csv"));
        var first = engine.claim("reader", LEASE).orElseThrow();
        var failure = catchThrowable(() -> engine.invoke(first));
        assertThat(failure)
                .isInstanceOf(DurqueException.class)
                .hasRootCauseInstanceOf(SQLException.class);
        assertThat(credits(id)).containsExactly(10L);
        assertThat(engine.find(id).orElseThrow().steps().get("import").checkpoint())
                .isEqualTo("page-1");
        assertThat(engine.fail(first, failure)).isTrue();

        var retry = engine.claim("replacement", LEASE).orElseThrow();
        assertThat(retry.attempt()).isEqualTo(2);
        assertThat(engine.complete(retry, engine.invoke(retry))).isTrue();
        var finished = engine.find(id).orElseThrow();
        assertThat(finished.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(finished.steps().get("import").output()).isEqualTo("resumed after page-1");
        assertThat(credits(id)).containsExactly(10L, 20L);
    }

    @Test
    void rejectedSqlRollsBackTheEntireCompletionAndLeavesTheLeaseForFailureHandling()
            throws Exception {
        var workflow =
                Workflow.builder("deposit", 1)
                        .step(
                                Step.named(
                                                "pay",
                                                context ->
                                                        StepResult.complete("paid")
                                                                .withEffect(sql -> {
                                                                    credit(
                                                                            sql,
                                                                            context.runId(),
                                                                            50);
                                                                    if (context.attempt() == 1) {
                                                                        credit(
                                                                                sql,
                                                                                context.runId(),
                                                                                -1);
                                                                    }
                                                                }))
                                        .retry(2, Duration.ZERO))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("payments", "deposit", 1, "cash-1", "50"));
        var first = engine.claim("cashier", LEASE).orElseThrow();
        var result = engine.invoke(first);
        var before = engine.find(id).orElseThrow();
        var failure = catchThrowable(() -> engine.complete(first, result));
        assertThat(failure)
                .isInstanceOf(EffectException.class)
                .hasRootCauseInstanceOf(SQLException.class);
        assertThat(engine.find(id)).contains(before);
        assertThat(credits(id)).isEmpty();
        assertThat(engine.fail(first, failure)).isTrue();

        var retry = engine.claim("cashier", LEASE).orElseThrow();
        assertThat(retry.attempt()).isEqualTo(2);
        assertThat(engine.complete(retry, engine.invoke(retry))).isTrue();
        assertThat(credits(id)).containsExactly(50L);
        assertThat(engine.find(id).orElseThrow().status()).isEqualTo(RunStatus.SUCCEEDED);
    }

    @Test
    void expiredFenceCannotActOnAReplacementLeaseEvenWhenWorkerNameIsReused() throws Exception {
        var workflow =
                Workflow.builder("renewal", 1)
                        .step(
                                Step.named(
                                                "renew",
                                                context ->
                                                        StepResult.complete("current")
                                                                .withEffect(sql ->
                                                                        credit(
                                                                                sql,
                                                                                context.runId(),
                                                                                30)))
                                        .retry(2, Duration.ZERO))
                        .build();
        var engine = new Durque(dataSource, List.of(workflow));
        var id = engine.submit(new Submission("renewals", "renewal", 1, "contract", "annual"));
        var expired = engine.claim("same-worker", Duration.ofMillis(120)).orElseThrow();
        await().pollInterval(Duration.ofMillis(10))
                .atMost(5, SECONDS)
                .until(() -> engine.reconcile(1) == 1);
        var current = engine.claim("same-worker", LEASE).orElseThrow();
        assertThat(current.fence()).isNotEqualTo(expired.fence());
        assertThat(current.attempt()).isEqualTo(2);
        var before = engine.find(id).orElseThrow();
        assertThat(engine.heartbeat(expired, LEASE)).isFalse();
        assertThatThrownBy(() -> engine.checkpoint(expired, "obsolete", sql -> credit(sql, id, 1)))
                .isInstanceOf(LostLeaseException.class);
        assertThat(
                        engine.complete(
                                expired,
                                StepResult.complete("stale").withEffect(sql -> credit(sql, id, 2))))
                .isFalse();
        assertThat(engine.fail(expired, new IllegalStateException("late failure"))).isFalse();
        assertThat(engine.find(id)).contains(before);
        assertThat(engine.complete(current, engine.invoke(current))).isTrue();
        assertThat(credits(id)).containsExactly(30L);
    }

    @Test
    void concurrentSpeculativeCommitsPublishOnlyTheWinningOutputAndEffect() throws Exception {
        var workflow = speculativeWorkflow("transfer");
        var first = new Durque(dataSource, List.of(workflow));
        var second = new Durque(dataSource, List.of(workflow));
        var id = first.submit(new Submission("transfers", "transfer", 1, "swift-1", "urgent"));
        var primary = first.claim("primary", LEASE).orElseThrow();
        assertThatThrownBy(() -> first.checkpoint(primary, "partial", sql -> credit(sql, id, 5)))
                .isInstanceOf(IllegalStateException.class);
        var hedge = claimHedge(second);
        assertThat(hedge.fence()).isNotEqualTo(primary.fence());
        assertThat(hedge.attempt()).isEqualTo(primary.attempt());
        assertThat(first.claim("third", LEASE)).isEmpty();
        var left = first.invoke(primary);
        var right = second.invoke(hedge);
        assertThat(credits(id)).isEmpty();

        var committed =
                race(() -> first.complete(primary, left), () -> second.complete(hedge, right));
        assertThat(committed).containsExactlyInAnyOrder(true, false);
        var winner = committed.getFirst() ? primary : hedge;
        assertThat(first.complete(primary, left)).isFalse();
        assertThat(second.complete(hedge, right)).isFalse();
        var finished = first.find(id).orElseThrow();
        assertThat(finished.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(finished.steps().get("post").output()).isEqualTo("fence-" + winner.fence());
        assertThat(credits(id)).containsExactly(winner.fence());
    }

    @Test
    void failedPrimaryCannotConsumeTheRetryWhileItsHedgeCanStillWin() throws Exception {
        var engine = new Durque(dataSource, List.of(speculativeWorkflow("dividend")));
        var id = engine.submit(new Submission("investors", "dividend", 1, "quarter-1", "payout"));
        var primary = engine.claim("primary", LEASE).orElseThrow();
        var hedge = claimHedge(engine);
        assertThat(engine.fail(primary, new IllegalStateException("primary lost upstream")))
                .isTrue();
        assertThat(engine.find(id).orElseThrow().steps().get("post").status())
                .isEqualTo(StepStatus.RUNNING);
        assertThat(engine.claim("third", LEASE)).isEmpty();
        assertThat(engine.complete(hedge, engine.invoke(hedge))).isTrue();
        assertThat(engine.find(id).orElseThrow().status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(credits(id)).containsExactly(hedge.fence());
    }

    private static Workflow recordWorkflow(String name, int version) {
        return Workflow.builder(name, version)
                .step(Step.named("record", context -> StepResult.complete(context.input())))
                .build();
    }

    private static Workflow speculativeWorkflow(String name) {
        return Workflow.builder(name, 1)
                .step(
                        Step.named(
                                        "post",
                                        context ->
                                                StepResult.complete("fence-" + context.fence())
                                                        .withEffect(sql ->
                                                                credit(
                                                                        sql,
                                                                        context.runId(),
                                                                        context.fence())))
                                .speculateAfter(Duration.ofMillis(5))
                                .retry(1, Duration.ZERO))
                .build();
    }

    private static Lease claimHedge(Durque engine) {
        var lease =
                await().pollInterval(Duration.ofMillis(10))
                        .atMost(5, SECONDS)
                        .until(() -> engine.claim("hedge", LEASE), Optional::isPresent)
                        .orElseThrow();
        assertThat(lease.speculative()).isTrue();
        return lease;
    }

    private static Optional<UUID> submitUnlessConflict(Durque engine, Submission request) {
        try {
            return Optional.of(engine.submit(request));
        } catch (IdempotencyConflictException conflict) {
            return Optional.empty();
        }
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

    private static void credit(Connection connection, UUID account, long amount)
            throws SQLException {
        try (var insert =
                connection.prepareStatement(
                        "insert into public.credits (account, amount) values (?, ?)")) {
            insert.setObject(1, account);
            insert.setLong(2, amount);
            insert.executeUpdate();
        }
    }

    private List<Long> credits(UUID account) throws SQLException {
        try (var connection = dataSource.getConnection();
                var query =
                        connection.prepareStatement(
                                "select amount from public.credits where account = ? order by amount")) {
            query.setObject(1, account);
            try (var rows = query.executeQuery()) {
                var amounts = new ArrayList<Long>();
                while (rows.next()) {
                    amounts.add(rows.getLong(1));
                }
                return amounts;
            }
        }
    }
}
