package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.durque.BucketPolicy;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;

@Execution(ExecutionMode.SAME_THREAD)
class TenantPauseIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(2);

    @AfterEach
    void resetQueues() {
        jdbc.execute("TRUNCATE durque.tenants, durque.buckets, durque.definitions CASCADE");
    }

    @Test
    void aPausedQueueKeepsItsPartialTurnWithoutEarningAnySkippedRounds() {
        var regular = workflow("regular", work().cost(2));
        var heavy = workflow("heavy", work().cost(5));
        var light = workflow("light", work());
        var engine = engine(regular, heavy, light);
        engine.configureTenant("gold", new TenantPolicy(3, 10));
        engine.configureTenant("silver", new TenantPolicy(1, 10));
        submit(engine, "gold", regular, "first");
        var first = take(engine);
        var waiting = submit(engine, "gold", regular, "next");
        engine.pauseTenant("gold", true);
        assertThat(engine.complete(first, StepResult.complete("done"))).isTrue();
        var expensive = submit(engine, "silver", heavy, "expensive");
        assertThat(take(engine).runId()).isEqualTo(expensive);

        // Gold has one credit left, not a fresh quantum or a share of Silver's five rounds.
        var cheap = submit(engine, "silver", light, "cheap");
        engine.pauseTenant("gold", false);
        assertThat(take(engine).runId()).isEqualTo(cheap);
        assertThat(take(engine).runId()).isEqualTo(waiting);
    }

    @Test
    void pausingHidesDelayedWorkAndForeignQuotaWakeupsButPreservesTheOriginalDueTime() {
        var live = workflow("live", work());
        var delayed = workflow("later", work().delay(Duration.ofHours(1)));
        var owner = engine(live);
        var scheduler = engine(delayed);
        owner.configureTenant("gold", new TenantPolicy(1, 1));
        submit(owner, "gold", live, "running");
        var lease = take(owner);
        var id = submit(scheduler, "gold", delayed, "later");
        var due = scheduler.find(id).orElseThrow().steps().get("work").dueAt();
        assertThat(scheduler.nextDeadline()).contains(lease.expiresAt());

        owner.pauseTenant("gold", true);
        assertThat(scheduler.nextDeadline()).isEmpty();
        assertThat(owner.nextDeadline()).contains(lease.expiresAt());
        assertThat(owner.heartbeat(lease, LEASE.plusMinutes(1))).isTrue();
        assertThat(owner.nextDeadline().orElseThrow()).isAfter(lease.expiresAt());
        assertThat(owner.complete(lease, StepResult.complete("done"))).isTrue();
        assertThat(scheduler.nextDeadline()).isEmpty();
        scheduler.pauseTenant("gold", false);
        assertThat(scheduler.nextDeadline()).contains(due);
        assertThat(scheduler.claim("early", LEASE)).isEmpty();
    }

    @Test
    void aDueHedgeWaitsForResumeAndCanWinDuringAnotherPause() {
        var flow = workflow("slow", work().speculateAfter(Duration.ofMillis(1)));
        var engine = engine(flow);
        submit(engine, "gold", flow, "slow");
        var primary = take(engine);
        engine.pauseTenant("gold", true);
        var hedgeAt = Timestamp.from(primary.expiresAt().minus(LEASE).plusMillis(1));
        await().atMost(5, SECONDS)
                .pollDelay(Duration.ZERO)
                .until(() ->
                        jdbc.queryForObject(
                                "SELECT clock_timestamp() >= ?", Boolean.class, hedgeAt));
        assertThat(engine.nextDeadline()).contains(primary.expiresAt());
        assertThat(engine.claim("hedge", LEASE)).isEmpty();
        engine.pauseTenant("gold", false);
        var hedge = take(engine);
        assertThat(hedge.speculative()).isTrue();
        engine.pauseTenant("gold", true);
        assertThat(engine.complete(hedge, StepResult.complete("won"))).isTrue();
        assertThat(engine.heartbeat(primary, LEASE)).isFalse();
        assertThat(engine.nextDeadline()).isEmpty();
    }

    @Test
    void abandonedLeasesAreStillReconciledButRetriesWaitForResume() {
        var flow = workflow("retry", work().retry(2, Duration.ZERO));
        var engine = engine(flow);
        var id = submit(engine, "gold", flow, "lost");
        var abandoned = engine.claim("gone", Duration.ofMillis(1)).orElseThrow();
        engine.pauseTenant("gold", true);
        assertThat(engine.nextDeadline()).contains(abandoned.expiresAt());
        await().atMost(5, SECONDS).pollDelay(Duration.ZERO).until(() -> engine.reconcile(1) == 1);
        assertThat(engine.find(id).orElseThrow().steps().get("work").status())
                .isEqualTo(StepStatus.READY);
        assertThat(engine.nextDeadline()).isEmpty();
        assertThat(engine.claim("blocked", LEASE)).isEmpty();
        engine.pauseTenant("gold", false);
        var retry = take(engine);
        assertThat(retry.attempt()).isEqualTo(2);
        assertThat(retry.fence()).isGreaterThan(abandoned.fence());
    }

    @Test
    void failureCanPlanCompensationButCannotDispatchItUntilResume() {
        var flow =
                Workflow.builder("booking", 1)
                        .step(work().compensate(_ -> StepResult.complete("released")))
                        .step(
                                Step.named("charge", _ -> StepResult.complete("paid"))
                                        .after("work")
                                        .retry(1, Duration.ZERO))
                        .build();
        var engine = engine(flow);
        var id = submit(engine, "gold", flow, "trip");
        assertThat(engine.complete(take(engine), StepResult.complete("reserved"))).isTrue();
        var charge = take(engine);
        engine.pauseTenant("gold", true);
        assertThat(engine.fail(charge, new IllegalStateException("declined"))).isTrue();
        assertThat(engine.find(id).orElseThrow().status()).isEqualTo(RunStatus.COMPENSATING);
        assertThat(engine.claim("undo", LEASE)).isEmpty();
        assertThat(engine.nextDeadline()).isEmpty();
        engine.pauseTenant("gold", false);
        var undo = take(engine);
        assertThat(undo.compensating()).isTrue();
        engine.pauseTenant("gold", true);
        assertThat(engine.complete(undo, StepResult.complete("released"))).isTrue();
        assertThat(engine.find(id).orElseThrow().status()).isEqualTo(RunStatus.COMPENSATED);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void aPauseAndAnOverlappingClaimSerializeAtTheTenantTurn(boolean pauseFirst) throws Exception {
        var flow = workflow("race", work());
        var worker = engine(flow);
        var admin = engine(flow);
        var first = submit(worker, "gold", flow, "first");
        submit(worker, "gold", flow, "next");
        var other = submit(worker, "silver", flow, "other");
        if (!pauseFirst) {
            // A single-statement claim takes relation locks before selecting any rows.
            // Gate the actual insert, where the tenant turn is necessarily reserved.
            jdbc.execute(
                    """
                    CREATE FUNCTION hold_grant() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        PERFORM pg_advisory_xact_lock(47);
                        RETURN NEW;
                    END; $$;
                    CREATE TRIGGER hold_grant AFTER INSERT ON durque.attempts
                        FOR EACH ROW WHEN (NEW.worker = 'racing') EXECUTE FUNCTION hold_grant()
                    """);
        }
        try (var threads = Executors.newVirtualThreadPerTaskExecutor();
                var gate = dataSource.getConnection();
                var sql = gate.createStatement()) {
            gate.setAutoCommit(false);
            // Hold either before queue selection or while committing the reserved turn.
            sql.execute(
                    pauseFirst
                            ? "LOCK TABLE durque.buckets IN ACCESS EXCLUSIVE MODE"
                            : "SELECT pg_advisory_xact_lock(47)");
            var claim = threads.submit(() -> worker.claim("racing", LEASE).orElseThrow());
            Future<?> pause;
            try {
                int claimant = waitingOn(gate.unwrap(PGConnection.class).getBackendPID());
                pause = threads.submit(() -> admin.pauseTenant("gold", true));
                if (pauseFirst) {
                    pause.get(5, SECONDS);
                } else {
                    waitingOn(claimant);
                }
            } finally {
                gate.rollback();
            }
            var admitted = claim.get(5, SECONDS);
            assertThat(admitted.runId()).isEqualTo(pauseFirst ? other : first);
            if (!pauseFirst) {
                pause.get(5, SECONDS);
                assertThat(take(worker).runId()).isEqualTo(other);
            }
            assertThat(worker.complete(admitted, StepResult.complete("done"))).isTrue();
            assertThat(worker.claim("blocked", LEASE)).isEmpty();
        }
    }

    @Test
    void pauseSurvivesRestartAndPolicyChangesWithoutSpendingOrRefillingSharedTokens() {
        var flow = workflow("metered", work().bucket("shared"));
        var first = engine(flow);
        assertThatThrownBy(() -> first.pauseTenant("gold", true))
                .isInstanceOf(NoSuchElementException.class);
        assertThatThrownBy(() -> first.pauseTenant("gold", false))
                .isInstanceOf(NoSuchElementException.class);
        first.configureBucket("shared", new BucketPolicy(2, 0.001));
        var waiting = submit(first, "gold", flow, "before");
        first.pauseTenant("gold", true);
        first.pauseTenant("gold", true);

        var restarted = engine(flow);
        restarted.configureTenant("gold", new TenantPolicy(100, 1));
        submit(restarted, "gold", flow, "during");
        var free = submit(restarted, "silver", flow, "free");
        var other = take(restarted);
        assertThat(other.runId()).isEqualTo(free);
        assertThat(restarted.complete(other, StepResult.complete("ok"))).isTrue();
        assertThat(first.claim("blocked", LEASE)).isEmpty();
        assertThat(first.nextDeadline()).isEmpty();

        restarted.pauseTenant("gold", false);
        restarted.pauseTenant("gold", false);
        var lastToken = take(first);
        assertThat(lastToken.runId()).isEqualTo(waiting);
        assertThat(first.complete(lastToken, StepResult.complete("done"))).isTrue();
        assertThat(restarted.claim("spent", LEASE)).isEmpty();
    }

    private int waitingOn(int blocker) {
        return await().atMost(5, SECONDS)
                .pollDelay(Duration.ZERO)
                .pollInterval(Duration.ofMillis(10))
                .until(
                        () ->
                                jdbc.queryForList(
                                        "SELECT pid FROM pg_locks WHERE NOT granted AND ? = ANY(pg_blocking_pids(pid))",
                                        Integer.class,
                                        blocker),
                        pids -> !pids.isEmpty())
                .getFirst();
    }

    private Durque engine(Workflow... flows) {
        return new Durque(dataSource, List.of(flows));
    }

    private static Step.Builder work() {
        return Step.named("work", ctx -> StepResult.complete(ctx.input()));
    }

    private static Workflow workflow(String name, Step.Builder step) {
        return Workflow.builder(name, 1).step(step).build();
    }

    private static UUID submit(Durque engine, String tenant, Workflow flow, String key) {
        return engine.submit(new Submission(tenant, flow.name(), flow.version(), key, key));
    }

    private static Lease take(Durque engine) {
        return engine.claim("worker", LEASE).orElseThrow();
    }
}
