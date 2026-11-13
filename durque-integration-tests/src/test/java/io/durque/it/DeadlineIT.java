package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.BucketPolicy;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class DeadlineIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(2);

    @Test
    void deadlinesRetainTheStoredInstantEvenAfterWorkOrReconciliationIsDue() throws SQLException {
        var workflow = workflow("deadline", work());
        var engine = new Durque(dataSource, List.of(workflow));
        var id = submit(engine, workflow, "now");
        var ready = engine.find(id).orElseThrow().steps().get("work").dueAt();
        assertThat(engine.nextDeadline()).contains(ready);

        var lease = engine.claim("gone", LEASE).orElseThrow();
        assertThat(engine.nextDeadline()).contains(lease.expiresAt());
        expire(lease);
        assertThat(engine.nextDeadline()).contains(lease.expiresAt().minus(LEASE));
    }

    @Test
    void anotherCatalogsLeaseCanHoldTheLastSlotForReadyWork() {
        var old = workflow("old", work());
        var current = workflow("current", work());
        var legacy = new Durque(dataSource, List.of(old));
        legacy.configureTenant(old.name(), new TenantPolicy(1, 1));
        submit(legacy, old, "running");
        var lease = legacy.claim("old", LEASE).orElseThrow();

        var engine = new Durque(dataSource, List.of(current));
        assertThat(engine.nextDeadline()).isEmpty();
        engine.submit(new Submission(old.name(), current.name(), 1, "waiting", ""));
        assertThat(engine.nextDeadline()).contains(lease.expiresAt());
    }

    @Test
    void missingBucketsAndOtherCatalogsCannotHideADelayedJob() {
        var other = workflow("unrelated", work());
        var legacy = new Durque(dataSource, List.of(other));
        submit(legacy, other, "running");
        legacy.claim("legacy", LEASE).orElseThrow();
        submit(legacy, other, "ready");

        var gated = workflow("unconfigured", work().bucket("pending"));
        var timer = workflow("precise", work().delay(Duration.ofMillis(3_600_007)));
        var engine = new Durque(dataSource, List.of(gated, timer));
        submit(engine, gated, "gated");
        assertThat(engine.nextDeadline()).isEmpty();
        var id = submit(engine, timer, "later");
        var due = engine.find(id).orElseThrow().steps().get("work").dueAt();
        assertThat(engine.nextDeadline()).contains(due);
    }

    @Test
    void aHedgeCanOnlyWakeTheWorkerWithALivePrimaryAndAFreeSlot() throws SQLException {
        var interval = Duration.ofSeconds(10);
        var workflow = workflow("hedge-deadline", work().speculateAfter(interval));
        var engine = new Durque(dataSource, List.of(workflow));
        engine.configureTenant(workflow.name(), new TenantPolicy(1, 1));
        submit(engine, workflow, "hedge");
        var primary = engine.claim("primary", LEASE).orElseThrow();
        assertThat(engine.nextDeadline()).contains(primary.expiresAt());
        engine.configureTenant(workflow.name(), new TenantPolicy(1, 2));
        var start = primary.expiresAt().minus(LEASE);
        assertThat(engine.nextDeadline()).contains(start.plus(interval));
        expire(primary);
        assertThat(engine.nextDeadline()).contains(start);
    }

    @Test
    void refillRoundsUpToTheFirstEligibleDatabaseMicrosecond() throws SQLException {
        var slow = workflow("third", work().bucket("third"));
        var fast = workflow("instant", work().bucket("instant"));
        var engine = new Durque(dataSource, List.of(slow, fast));
        var at = Instant.parse("2100-01-01T00:00:00.123456Z");
        deplete(engine, slow, 3, at);
        assertThat(engine.nextDeadline()).contains(at.plusNanos(333_334_000));
        deplete(engine, fast, Double.MAX_VALUE, at);
        assertThat(engine.nextDeadline()).contains(at.plusNanos(1_000));
    }

    private void deplete(Durque engine, Workflow workflow, double rate, Instant at)
            throws SQLException {
        engine.configureBucket(workflow.name(), new BucketPolicy(1, rate));
        submit(engine, workflow, "queued");
        try (var c = dataSource.getConnection();
                var update =
                        c.prepareStatement(
                                "UPDATE durque.buckets SET tokens = 0, updated_at = ? WHERE name = ?")) {
            update.setTimestamp(1, Timestamp.from(at));
            update.setString(2, workflow.name());
            update.executeUpdate();
        }
    }

    @Test
    void oneEmptyClaimCannotLeaveAnotherAbandonedLeaseAsleepUntilTheNextPoll() throws SQLException {
        var terminal = workflow("terminal", work().retry(1, Duration.ZERO));
        var retryable = workflow("recoverable", work().retry(2, Duration.ZERO));
        var engine = new Durque(dataSource, List.of(terminal, retryable));
        var failed = submit(engine, terminal, "abandoned");
        var first = engine.claim("gone", LEASE).orElseThrow();
        var recovered = submit(engine, retryable, "abandoned");
        var second = engine.claim("gone", LEASE).orElseThrow();
        expire(first);
        expire(second);

        var config =
                new WorkerConfig(
                        "recover",
                        1,
                        1,
                        Duration.ofSeconds(5),
                        Duration.ofMinutes(1),
                        Duration.ofSeconds(1));
        try (Worker _ = engine.start(config)) {
            await().atMost(Duration.ofSeconds(5))
                    .until(() ->
                            engine.find(recovered).orElseThrow().status() == RunStatus.SUCCEEDED);
        }
        assertThat(engine.find(failed).orElseThrow().status()).isEqualTo(RunStatus.FAILED);
        assertThat(engine.find(recovered).orElseThrow().steps().get("work").attempt()).isEqualTo(2);
    }

    // Simulate a worker that vanished at acquisition, without depending on a race with the clock.
    private void expire(Lease lease) throws SQLException {
        try (var c = dataSource.getConnection();
                var update =
                        c.prepareStatement(
                                "UPDATE durque.attempts SET expires_at = started_at WHERE fence = ?")) {
            update.setLong(1, lease.fence());
            update.executeUpdate();
        }
    }

    private static Workflow workflow(String name, Step.Builder step) {
        return Workflow.builder(name, 1).step(step).build();
    }

    private static Step.Builder work() {
        return Step.named("work", context -> StepResult.complete("done"));
    }

    private static UUID submit(Durque engine, Workflow workflow, String key) {
        return engine.submit(new Submission(workflow.name(), workflow.name(), 1, key, ""));
    }
}
