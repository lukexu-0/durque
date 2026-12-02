package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.BucketPolicy;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.math.BigDecimal;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class DispatchIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(2);

    @Test
    void twoDispatchersShareTurnsAndCarryUnusedCreditAcrossVariableCostClaims() {
        Workflow heavy = workflow("heavy", work().cost(2));
        Workflow light = workflow("light", work());
        Durque first = engine(heavy, light);
        Durque second = engine(heavy, light);
        first.configureTenant("gold", new TenantPolicy(3, 20));
        first.configureTenant("silver", new TenantPolicy(1, 20));
        for (int i = 0; i < 8; i++) {
            submit(first, "gold", heavy, "heavy-" + i);
            submit(first, "silver", light, "light-" + i);
        }

        var order = new ArrayList<String>();
        for (int i = 0; i < 10; i++) {
            Durque dispatcher = i % 2 == 0 ? first : second;
            order.add(take(dispatcher).workflow());
        }
        // Two rounds of 3:1 service buy three cost-2 jobs and two cost-1 jobs.
        assertThat(order)
                .containsExactly(
                        "heavy", "light", "heavy", "heavy", "light", "heavy", "light", "heavy",
                        "heavy", "light");
    }

    @Test
    void emptyRoundsAreWorkConservingAndCheapArrivalsCannotStarveAnExpensiveHead() {
        Workflow expensive = workflow("expensive", work().cost(100));
        Workflow cheap = workflow("cheap", work());
        Workflow medium = workflow("medium", work().cost(50));
        Durque engine = engine(expensive, cheap, medium);
        engine.configureTenant("mixed", new TenantPolicy(1, 10));
        engine.configureTenant("double", new TenantPolicy(2, 10));
        submit(engine, "mixed", expensive, "head");
        submit(engine, "mixed", cheap, "behind");
        for (int i = 0; i < 4; i++) {
            submit(engine, "double", medium, "medium-" + i);
        }

        // The two queues are funded every 100 and 25 rounds respectively. The first
        // tenant wins the tie at round 100; its cheap job must wait until round 101.
        var order = new ArrayList<String>();
        for (int i = 0; i < 6; i++) {
            order.add(take(engine).workflow());
        }
        assertThat(order)
                .containsExactly("medium", "medium", "medium", "expensive", "medium", "cheap");
    }

    // With one job per continuously eligible queue, literal round-by-round service is
    // ordered by the first affordable visit, with initial rotation order breaking ties.
    @ParameterizedTest
    @ValueSource(ints = {1, 2, 33, 65})
    void skipsOnlyEmptyRoundsAcrossPageBoundaries(int size) {
        record Due(UUID id, int visit) {}
        var flows = new ArrayList<Workflow>();
        var expected = new ArrayList<Due>();
        for (int i = 0; i < size; i++) {
            flows.add(workflow("q" + size + "-" + i, work().cost(100 - i % 7)));
        }
        Durque engine = new Durque(dataSource, flows);
        for (int i = 0; i < size; i++) {
            int weight = 1 + i % 9;
            var flow = flows.get(i);
            engine.configureTenant(flow.name(), new TenantPolicy(weight, 1));
            UUID id = submit(engine, flow.name(), flow, "order");
            int visits = 1;
            while (visits * weight < flow.step("work").cost()) {
                visits++;
            }
            expected.add(new Due(id, visits));
        }
        expected.sort(Comparator.comparingInt(Due::visit));
        for (var due : expected) {
            assertThat(take(engine).runId()).isEqualTo(due.id());
        }
    }

    @ParameterizedTest
    @ValueSource(doubles = {1e-25, 1e-10, 0.0001234567891234567})
    void everyCommittedDebitPreservesExactFractionalProgress(double rate) throws SQLException {
        String name = "precise" + Long.toHexString(Double.doubleToLongBits(rate));
        Workflow flow = workflow(name, work().bucket(name));
        Durque engine = engine(flow);
        engine.configureBucket(name, new BucketPolicy(5, rate));
        try (var c = dataSource.getConnection();
                var read =
                        c.prepareStatement(
                                "SELECT tokens, updated_at FROM durque.buckets WHERE name = ?")) {
            read.setString(1, name);
            Instant first = null;
            for (int spent = 1; spent <= 5; spent++) {
                UUID id = submit(engine, name, flow, "key" + spent);
                assertThat(take(engine).runId()).isEqualTo(id);
                try (var row = read.executeQuery()) {
                    assertThat(row.next()).isTrue();
                    var now = row.getTimestamp(2).toInstant();
                    if (first == null) {
                        first = now;
                    }
                    var elapsed = BigDecimal.valueOf(Duration.between(first, now).toNanos(), 9);
                    var earned = elapsed.multiply(BigDecimal.valueOf(rate));
                    assertThat(row.getBigDecimal(1))
                            .isEqualByComparingTo(BigDecimal.valueOf(5 - spent).add(earned));
                }
            }
        }
    }

    @Test
    void aFullQueueCannotIdleOtherTenantsAndCompletionReleasesItsSlot() {
        Workflow flow = workflow("quota", work());
        Durque first = engine(flow);
        Durque second = engine(flow);
        first.configureTenant("limited", new TenantPolicy(100, 1));
        UUID running = submit(first, "limited", flow, "first");
        Lease lease = take(first);
        assertThat(lease.runId()).isEqualTo(running);

        UUID queued = submit(first, "limited", flow, "second");
        UUID other = submit(first, "available", flow, "other");
        assertThat(take(second).runId()).isEqualTo(other);
        assertThat(second.claim("another", LEASE)).isEmpty();
        assertThat(first.complete(lease, StepResult.complete("done"))).isTrue();
        assertThat(take(second).runId()).isEqualTo(queued);
    }

    @Test
    void unsupportedVersionsAndIncompatibleRevisionsDoNotHideCompatibleWork() {
        Workflow old = workflow("rolling", work());
        Workflow current = Workflow.builder("rolling", 2).step(work()).build();
        Workflow incompatible =
                Workflow.builder("rolling", 1).revision("different").step(work()).build();
        Durque submitter = engine(old, current);
        Durque worker = engine(incompatible, current);
        UUID previous = submit(submitter, "rollout", old, "old");
        UUID compatible = submit(submitter, "rollout", current, "new");

        assertThat(take(worker).runId()).isEqualTo(compatible);
        assertThat(worker.claim("another", LEASE)).isEmpty();
        assertThat(take(engine(old)).runId()).isEqualTo(previous);
    }

    @Test
    void missingOrSpentBucketDoesNotBlockOtherWorkAndReconfigurationDoesNotMintTokens() {
        Workflow gated = workflow("gated", work().bucket("shared").cost(100));
        Workflow open = workflow("open", work());
        Durque first = engine(gated, open);
        Durque second = engine(gated, open);
        UUID waiting = submit(first, "publisher", gated, "before-config");
        UUID free = submit(first, "publisher", open, "free");
        assertThat(take(second).runId()).isEqualTo(free);
        assertThat(first.claim("unconfigured", LEASE)).isEmpty();

        var policy = new BucketPolicy(1, 0.001);
        first.configureBucket("shared", policy);
        assertThat(take(first).runId()).isEqualTo(waiting);
        submit(second, "subscriber", gated, "blocked");
        UUID unrelated = submit(second, "subscriber", open, "unrelated");
        second.configureBucket("shared", policy);
        assertThat(take(second).runId()).isEqualTo(unrelated);
        assertThat(first.claim("spent", LEASE)).isEmpty();
    }

    @Test
    void competingTenantsShareOnePhysicalTokenAndRefillAtTheConfiguredRate() throws Exception {
        Workflow flow = workflow("metered", work().bucket("meter"));
        Durque left = engine(flow);
        Durque right = engine(flow);
        left.configureBucket("meter", new BucketPolicy(1, 0.001));
        UUID a = submit(left, "left", flow, "a");
        UUID b = submit(right, "right", flow, "b");
        var start = new CyclicBarrier(2);
        Instant beforeRace = databaseTime();
        Lease winner;
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var one =
                    pool.submit(() -> {
                        start.await();
                        return left.claim("left", LEASE);
                    });
            var two =
                    pool.submit(() -> {
                        start.await();
                        return right.claim("right", LEASE);
                    });
            var winners = List.of(one.get(), two.get()).stream().flatMap(Optional::stream).toList();
            assertThat(winners).hasSize(1);
            winner = winners.getFirst();
        }
        assertThat(left.complete(winner, StepResult.complete("done"))).isTrue();
        assertThat(right.nextDeadline().orElseThrow())
                .isBetween(
                        beforeRace.plusSeconds(1000),
                        winner.expiresAt().minus(LEASE).plusSeconds(1000));
        assertThat(right.claim("before-refill", LEASE)).isEmpty();

        // Change only the refill rate. Avoid waiting for the original 1000-second interval.
        right.configureBucket("meter", new BucketPolicy(1, 100));
        Lease next =
                await().atMost(Duration.ofSeconds(5))
                        .until(() -> left.claim("after-refill", LEASE), Optional::isPresent)
                        .orElseThrow();
        assertThat(next.runId()).isEqualTo(winner.runId().equals(a) ? b : a);
    }

    @Test
    void aHedgeSharesTheRoundButRequiresItsOwnQuotaSlotAndToken() {
        Workflow flow =
                workflow("slow", work().speculateAfter(Duration.ofMillis(1)).bucket("hedges"));
        Durque first = engine(flow);
        Durque second = engine(flow);
        first.configureBucket("hedges", new BucketPolicy(3, 0.001));
        first.configureTenant("hedging", new TenantPolicy(1, 1));
        submit(first, "hedging", flow, "slow");
        Lease primary = take(first);
        awaitDatabaseTime(primary.expiresAt().minus(LEASE).plusMillis(1));
        assertThat(second.claim("over-quota", LEASE)).isEmpty();

        first.configureTenant("hedging", new TenantPolicy(1, 10));
        Lease hedge = second.claim("hedger", LEASE).orElseThrow();
        assertThat(hedge.speculative()).isTrue();
        assertThat(hedge.runId()).isEqualTo(primary.runId());
        assertThat(hedge.attempt()).isEqualTo(primary.attempt()).isEqualTo(1);
        assertThat(hedge.fence()).isGreaterThan(primary.fence());
        assertThat(first.claim("third-copy", LEASE)).isEmpty();
        assertThat(second.complete(hedge, StepResult.complete("fast"))).isTrue();
        assertThat(first.heartbeat(primary, LEASE)).isFalse();

        UUID last = submit(first, "hedging", flow, "last-token");
        assertThat(take(first).runId()).isEqualTo(last);
        submit(first, "hedging", flow, "no-tokens");
        assertThat(second.claim("over-budget", LEASE)).isEmpty();
    }

    @Test
    void heartbeatRequiresItsOwnerAndCannotReviveAFailedOrExpiredAttempt() {
        Workflow flow = workflow("pulse", work().retry(1, Duration.ZERO));
        Durque engine = engine(flow);
        submit(engine, "pulses", flow, "failed");
        Lease active = take(engine);
        // Only the expiry copy may differ after renewal. Every component of physical identity
        // and the immutable workflow binding must match the store for every kind of write.
        for (int field = 0; field < 9; field++) {
            var impostor =
                    new Lease(
                            field == 0 ? new UUID(0, 1) : active.runId(),
                            field == 1 ? "alien" : active.workflow(),
                            field == 2 ? 0 : active.version(),
                            field == 3 ? "other" : active.step(),
                            field == 4 ? 2 : active.attempt(),
                            field == 5 ? -1 : active.fence(),
                            field == 6 ? "not-the-owner" : active.worker(),
                            field == 7,
                            field == 8,
                            active.expiresAt());
            assertThat(engine.heartbeat(impostor, LEASE.plusHours(1)))
                    .as("field %d", field)
                    .isFalse();
        }
        assertThat(engine.nextDeadline()).contains(active.expiresAt());
        assertThat(engine.heartbeat(active, LEASE.plusMinutes(1))).isTrue();
        assertThat(engine.nextDeadline().orElseThrow()).isAfter(active.expiresAt());
        assertThat(engine.fail(active, new IllegalStateException("handler failed"))).isTrue();
        assertThat(engine.heartbeat(active, LEASE)).isFalse();

        submit(engine, "pulses", flow, "expired");
        Lease expired = engine.claim("departed", Duration.ofMillis(150)).orElseThrow();
        awaitDatabaseTime(expired.expiresAt());
        assertThat(engine.heartbeat(expired, LEASE)).isFalse();
        assertThat(engine.complete(expired, StepResult.complete("too late"))).isFalse();
    }

    @Test
    void anUnrepresentableRefillTimeCannotHideAnotherTimer() {
        Workflow frozen = workflow("frozen", work().bucket("frozen"));
        Workflow timer = workflow("timer", work().delay(Duration.ofHours(1)));
        Durque engine = engine(frozen, timer);
        engine.configureBucket("frozen", new BucketPolicy(1, 1e-30));
        submit(engine, "timers", frozen, "initial");
        assertThat(engine.complete(take(engine), StepResult.complete("done"))).isTrue();
        submit(engine, "timers", frozen, "blocked");
        assertThat(engine.nextDeadline()).isEmpty();

        UUID delayed = submit(engine, "timers", timer, "delayed");
        Instant due = engine.find(delayed).orElseThrow().steps().get("work").dueAt();
        assertThat(engine.nextDeadline()).contains(due);
    }

    @Test
    void lockedRunsAndBucketsDoNotBlockUnrelatedReadyWorkInTheSameQueue() throws Exception {
        Workflow flow = workflow("locked", work());
        Workflow gated = workflow("lockedBucket", work().bucket("locked"));
        Durque engine = engine(flow, gated);
        engine.configureBucket("locked", new BucketPolicy(1, 0.001));
        UUID locked = submit(engine, "locks", flow, "locked");
        UUID waiting = submit(engine, "locks", gated, "waiting");
        UUID next = submit(engine, "locks", flow, "available");
        try (var pool = Executors.newVirtualThreadPerTaskExecutor();
                var blocker = dataSource.getConnection()) {
            blocker.setAutoCommit(false);
            try (var lock =
                    blocker.prepareStatement(
                            """
                            SELECT r.id FROM durque.runs r CROSS JOIN durque.buckets b
                            WHERE r.id = ? AND b.name = 'locked' FOR UPDATE OF r, b
                            """)) {
                lock.setObject(1, locked);
                lock.execute();
                var claim = pool.submit(() -> take(engine));
                assertThat(claim.get(5, TimeUnit.SECONDS).runId()).isEqualTo(next);
            } finally {
                blocker.rollback();
            }
        }
        assertThat(take(engine).runId()).isEqualTo(locked);
        assertThat(take(engine).runId()).isEqualTo(waiting);
    }

    private Instant databaseTime() throws SQLException {
        try (var c = dataSource.getConnection();
                var query = c.createStatement();
                var row = query.executeQuery("SELECT clock_timestamp()")) {
            row.next();
            return row.getTimestamp(1).toInstant();
        }
    }

    private void awaitDatabaseTime(Instant instant) {
        await().pollDelay(Duration.ZERO)
                .pollInterval(Duration.ofMillis(10))
                .atMost(Duration.ofSeconds(5))
                .until(() -> !databaseTime().isBefore(instant));
    }

    private Durque engine(Workflow... workflows) {
        return new Durque(dataSource, List.of(workflows));
    }

    private static Workflow workflow(String name, Step.Builder step) {
        return Workflow.builder(name, 1).step(step).build();
    }

    private static Step.Builder work() {
        return Step.named("work", context -> StepResult.complete(context.input()));
    }

    private static UUID submit(Durque engine, String tenant, Workflow workflow, String key) {
        return engine.submit(new Submission(tenant, workflow.name(), workflow.version(), key, key));
    }

    private static Lease take(Durque engine) {
        return engine.claim("worker", LEASE).orElseThrow();
    }
}
