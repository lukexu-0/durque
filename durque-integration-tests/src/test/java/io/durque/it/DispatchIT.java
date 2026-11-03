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
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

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
