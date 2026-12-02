package io.durque.it;

import static io.durque.it.WorkerIT.single;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.BucketPolicy;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.WorkerConfig;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.JdbcTemplate;

@Execution(ExecutionMode.SAME_THREAD)
class DeadlineIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(2);

    @AfterEach
    void resetQueues() {
        new JdbcTemplate(dataSource)
                .execute("TRUNCATE durque.tenants, durque.buckets, durque.definitions CASCADE");
    }

    @ParameterizedTest
    @ValueSource(longs = {0, 1, 500_000, 999_999})
    void localCommitsWakeAnIdlePoolAndDeadlineBudgetMatchesStorage(long subMillis) {
        var flow = workflow("local", work());
        var engine = new Durque(dataSource, List.of(flow));
        var ttl = Duration.ofSeconds(5).plusNanos(subMillis);
        var config = new WorkerConfig("local", 1, 1, ttl, LEASE, LEASE);
        var id = submit(engine, flow, "manual");
        var raw = engine.claim("manual", ttl).orElseThrow();
        var start =
                new JdbcTemplate(dataSource)
                        .queryForObject(
                                "SELECT started_at FROM durque.attempts WHERE fence = ?",
                                Timestamp.class,
                                raw.fence());
        assertThat(Duration.between(start.toInstant(), raw.expiresAt())).isEqualTo(config.lease());
        assertThat(engine.complete(raw, StepResult.complete("manual"))).isTrue();
        try (var worker = engine.start(config)) {
            for (int i = 0; i < 3; i++) {
                await().atMost(Duration.ofSeconds(3))
                        .during(Duration.ofMillis(50))
                        .pollInterval(Duration.ofMillis(10))
                        .until(() -> worker.active() == 0);
                var run = i == 0 ? engine.fork(id, 1, "fork") : submit(engine, flow, "input" + i);
                await().atMost(Duration.ofSeconds(5))
                        .pollInterval(Duration.ofMillis(10))
                        .until(() ->
                                engine.find(run).orElseThrow().status() == RunStatus.SUCCEEDED);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 3})
    void aForeignLeaseCountsOnlyWhenItSaturatesATenantWithSupportedWork(int slots) {
        var old = workflow("old", work());
        var legacy = new Durque(dataSource, List.of(old));
        legacy.configureTenant("old", new TenantPolicy(1, slots));
        var leases = new ArrayList<Lease>();
        for (int i = 0; i < slots; i++) {
            submit(legacy, old, "running" + i);
            leases.add(legacy.claim("legacy", LEASE).orElseThrow());
        }
        submit(legacy, old, "unsupported");
        var gated = workflow("gated", work().bucket("pending"));
        var timer = workflow("precise", work().delay(Duration.ofMillis(3_600_007)));
        var current = workflow("current", work());
        var engine = new Durque(dataSource, List.of(gated, timer, current));
        assertThat(engine.nextDeadline()).isEmpty();
        submit(engine, gated, "free");
        engine.submit(new Submission("old", "gated", 1, "missing", ""));
        assertThat(engine.nextDeadline()).isEmpty();
        var later = submit(engine, timer, "later");
        assertThat(engine.nextDeadline()).contains(due(engine, later));
        var waiting = engine.submit(new Submission("old", "current", 1, "waiting", ""));
        assertThat(engine.nextDeadline()).contains(leases.getFirst().expiresAt());
        assertThat(engine.claim("early", LEASE)).isEmpty();
        assertThat(legacy.complete(leases.getLast(), StepResult.complete("ok"))).isTrue();
        assertThat(engine.nextDeadline()).contains(due(engine, waiting));
        assertThat(engine.claim("available", LEASE).orElseThrow().runId()).isEqualTo(waiting);
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 10_000, 120_000, 120_001})
    void hedgeRequiresALivePrimaryAndAnotherSlot(long intervalMs) {
        var workflow = workflow("hedge", work().speculateAfter(Duration.ofMillis(intervalMs)));
        var engine = new Durque(dataSource, List.of(workflow));
        engine.configureTenant("hedge", new TenantPolicy(1, 1));
        var id = submit(engine, workflow, "now");
        assertThat(engine.nextDeadline()).contains(due(engine, id));
        var primary = engine.claim("primary", LEASE).orElseThrow();
        assertThat(engine.nextDeadline()).contains(primary.expiresAt());
        engine.configureTenant("hedge", new TenantPolicy(1, 2));
        var start = primary.expiresAt().minus(LEASE);
        assertThat(engine.nextDeadline())
                .contains(start.plusMillis(Math.min(intervalMs, LEASE.toMillis())));
        expireAll();
        assertThat(engine.nextDeadline()).contains(start);
    }

    @Test
    void quotaThenRefillAtTheFirstEligibleMicrosecondAcrossFiniteRates() {
        var old = workflow("old", work());
        var legacy = new Durque(dataSource, List.of(old));
        legacy.configureTenant("old", new TenantPolicy(1, 1));
        submit(legacy, old, "running");
        var lease = legacy.claim("legacy", LEASE).orElseThrow();
        var metered = workflow("metered", work().bucket("meter"));
        var fast = workflow("instant", work().bucket("instant"));
        var engine = new Durque(dataSource, List.of(metered, fast));
        engine.submit(new Submission("old", "metered", 1, "waiting", ""));
        var at = Instant.parse("2100-01-01T00:00:00.123456Z");
        balance(engine, "meter", 3, 0, at);
        assertThat(engine.nextDeadline()).contains(lease.expiresAt());
        engine.configureTenant("old", new TenantPolicy(1, 2));
        for (double rate :
                new double[] {Double.MIN_VALUE, 0.125, 7, 1_000_000, Double.MAX_VALUE, 3}) {
            for (double tokens : new double[] {0.999999, 0.5, 0}) {
                balance(engine, "meter", rate, tokens, at);
                var deadline =
                        assertThat(engine.nextDeadline()).as("rate %s, tokens %s", rate, tokens);
                if (rate == Double.MIN_VALUE) {
                    deadline.isEmpty(); // Refill is beyond Instant.MAX.
                } else {
                    var needed = BigDecimal.ONE.subtract(BigDecimal.valueOf(tokens));
                    var seconds = needed.divide(BigDecimal.valueOf(rate), 6, RoundingMode.CEILING);
                    deadline.contains(
                            at.plus(seconds.unscaledValue().longValueExact(), ChronoUnit.MICROS));
                }
                assertThat(engine.claim("before-refill", LEASE)).isEmpty();
            }
        }
        submit(engine, fast, "queued");
        balance(engine, "instant", Double.MAX_VALUE, 0, at);
        assertThat(engine.nextDeadline()).contains(at.plusNanos(1_000));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 4})
    void emptyClaimsCannotLeaveEarlierOverdueReconciliationAsleep(int abandoned) {
        var terminal = workflow("terminal", work().retry(1, Duration.ZERO));
        var retryable = workflow("recoverable", work().retry(2, Duration.ZERO));
        var timer = workflow("later", work().delay(Duration.ofHours(1)));
        var engine = new Durque(dataSource, List.of(terminal, retryable, timer));
        var failed = new ArrayList<UUID>();
        for (int i = 0; i < abandoned; i++) {
            failed.add(submit(engine, terminal, "abandoned" + i));
            engine.claim("gone", LEASE).orElseThrow();
        }
        var recovered = submit(engine, retryable, "recover");
        engine.claim("gone", LEASE).orElseThrow();
        var later = submit(engine, timer, "later");
        var first = engine.nextDeadline().orElseThrow().minus(LEASE);
        expireAll();
        assertThat(engine.nextDeadline()).contains(first);
        try (var _ = engine.start(single("recover", 5000, 60_000))) {
            await().atMost(Duration.ofSeconds(5))
                    .until(() ->
                            engine.find(recovered).orElseThrow().status() == RunStatus.SUCCEEDED);
        }
        assertThat(failed)
                .allSatisfy(id ->
                        assertThat(engine.find(id).orElseThrow().status())
                                .isEqualTo(RunStatus.FAILED));
        assertThat(engine.find(recovered).orElseThrow().steps().get("work").attempt()).isEqualTo(2);
        assertThat(engine.nextDeadline()).contains(due(engine, later));
    }

    private void balance(Durque engine, String bucket, double rate, double tokens, Instant at) {
        engine.configureBucket(bucket, new BucketPolicy(1, rate));
        new JdbcTemplate(dataSource)
                .update(
                        "UPDATE durque.buckets SET tokens = ?, updated_at = ? WHERE name = ?",
                        tokens,
                        Timestamp.from(at),
                        bucket);
    }

    private void expireAll() {
        new JdbcTemplate(dataSource)
                .update(
                        "UPDATE durque.attempts SET expires_at = started_at WHERE status = 'ACTIVE'");
    }

    private static Instant due(Durque engine, UUID id) {
        return engine.find(id).orElseThrow().steps().get("work").dueAt();
    }

    private static Workflow workflow(String name, Step.Builder step) {
        return Workflow.builder(name, 1).step(step).build();
    }

    private static Step.Builder work() {
        return Step.named("work", ctx -> StepResult.complete("done"));
    }

    private static UUID submit(Durque engine, Workflow workflow, String key) {
        return engine.submit(new Submission(workflow.name(), workflow.name(), 1, key, ""));
    }
}
