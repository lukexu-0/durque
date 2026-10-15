package io.durque.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.durque.RunStatus;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Workflow;
import io.durque.testing.Simulation.Event;
import io.durque.testing.Simulation.Kind;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;

class SimulationTest {
    private static final Duration SECOND = Duration.ofSeconds(1);

    @Test
    void equalTimeRacesReplayWithoutSerializingIndependentActions() {
        Workflow workflow =
                Workflow.builder("parallel", 1)
                        .step(Step.named("left", ctx -> StepResult.complete("A")))
                        .step(Step.named("right", ctx -> StepResult.complete("B")))
                        .step(
                                Step.named(
                                                "join",
                                                ctx ->
                                                        StepResult.complete(
                                                                ctx.outputs().get("left")
                                                                        + ctx.outputs()
                                                                                .get("right")))
                                        .after("left", "right")
                                        .delay(SECOND))
                        .build();

        Simulation first = race(workflow, 17);
        assertThat(first.history()).isEqualTo(race(workflow, 17).history());
        assertThat(
                        LongStream.range(0, 20)
                                .mapToObj(seed -> firstCommit(race(workflow, seed)))
                                .distinct()
                                .toList())
                .containsExactlyInAnyOrder("left", "right");
    }

    private static Simulation race(Workflow workflow, long seed) {
        Simulation sim =
                new Simulation(seed, 2).latency(attempt -> SECOND).start(workflow, "input");
        assertThat(sim.advance(Duration.ZERO)).isEqualTo(RunStatus.RUNNING);
        assertThat(sim.steps().get("left").status()).isEqualTo(StepStatus.RUNNING);
        assertThat(sim.steps().get("right").status()).isEqualTo(StepStatus.RUNNING);
        assertThat(sim.steps().get("join").status()).isEqualTo(StepStatus.WAITING);
        sim.advance(SECOND);
        assertThat(sim.steps().get("join").dueAt()).isEqualTo(Instant.EPOCH.plusSeconds(2));
        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(sim.steps().get("join").output()).isEqualTo("AB");
        assertThat(sim.clock().instant()).isEqualTo(Instant.EPOCH.plusSeconds(3));
        return sim;
    }

    private static String firstCommit(Simulation sim) {
        return sim.history().stream()
                .filter(event -> event.kind() == Simulation.Kind.COMMITTED)
                .findFirst()
                .orElseThrow()
                .attempt()
                .step();
    }

    @Test
    void aCrashLosesTheReplyButAnotherWorkerResumesFromTheLastDistinctCheckpoint() {
        List<String> keys = new ArrayList<>();
        Simulation sim =
                new Simulation(42, 2)
                        .lease(Duration.ofSeconds(3))
                        .latency(attempt -> SECOND)
                        .crash(0, Duration.ofMillis(500), Duration.ofSeconds(6));
        Workflow workflow =
                Workflow.builder("pages", 1)
                        .step(
                                Step.named(
                                                "read",
                                                ctx -> {
                                                    keys.add(ctx.idempotencyKey());
                                                    if (ctx.checkpoint() == null) {
                                                        ctx.save("p1");
                                                        ctx.save("p2");
                                                        ctx.save("p1");
                                                        return StepResult.complete("lost");
                                                    }
                                                    return StepResult.complete(
                                                            ctx.input()
                                                                    + ":"
                                                                    + ctx.checkpoint()
                                                                    + ":"
                                                                    + sim.clock().instant());
                                                })
                                        .retry(2, SECOND))
                        .build();

        sim.start(workflow, "book");
        assertThat(sim.advance(Duration.ofSeconds(3))).isEqualTo(RunStatus.RUNNING);
        assertThat(sim.steps().get("read").dueAt()).isEqualTo(Instant.EPOCH.plusSeconds(4));
        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(sim.steps().get("read").output()).isEqualTo("book:p2:1970-01-01T00:00:04Z");
        assertThat(keys).hasSize(2);
        assertThat(keys.getLast()).isEqualTo(keys.getFirst());
        assertThat(events(sim, Kind.STARTED))
                .extracting(event -> event.attempt().worker())
                .containsExactly(0, 1);
        assertThat(events(sim, Kind.COMMITTED))
                .extracting(event -> event.attempt().round())
                .containsExactly(2);
    }

    @Test
    void healingAtTheLeaseDeadlineCannotResurrectABufferedCompletion() {
        Simulation sim =
                new Simulation(8, 2)
                        .lease(Duration.ofSeconds(3))
                        .latency(attempt -> SECOND)
                        .partition(0, Duration.ofMillis(500), Duration.ofMillis(2500))
                        .start(retryable(), "");
        assertThat(sim.advance(Duration.ofSeconds(2))).isEqualTo(RunStatus.RUNNING);
        assertThat(sim.steps().get("fetch").output()).isNull();
        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(sim.steps().get("fetch").output()).isEqualTo("round 2");
        assertThat(events(sim, Kind.STALE))
                .extracting(Event::at)
                .containsExactly(Instant.EPOCH.plusSeconds(3));
    }

    @Test
    void adjacentFailuresDoNotCreateAWindowForAnEarlyCommit() {
        Simulation sim =
                new Simulation(12, 1)
                        .latency(attempt -> Duration.ofMillis(750))
                        .databaseDown(Duration.ofMillis(500), Duration.ofMillis(500))
                        .partition(0, SECOND, SECOND)
                        .start(retryable(), "");
        assertThat(sim.advance(SECOND)).isEqualTo(RunStatus.RUNNING);
        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(sim.steps().get("fetch").output()).isEqualTo("round 1");
        assertThat(events(sim, Kind.COMMITTED))
                .extracting(Event::at)
                .containsExactly(Instant.EPOCH.plusSeconds(2));
    }

    @Test
    void aDatabaseOutageDefersReconciliationUntilTheDatabaseRecovers() {
        Simulation sim =
                new Simulation(60, 2)
                        .lease(Duration.ofSeconds(3))
                        .latency(attempt -> Duration.ofSeconds(5))
                        .databaseDown(Duration.ofMillis(4500), Duration.ofMillis(3500))
                        .start(retryable(), "");
        assertThat(sim.advance(Duration.ofMillis(7900))).isEqualTo(RunStatus.RUNNING);
        assertThat(sim.steps().get("fetch").status()).isEqualTo(StepStatus.RUNNING);
        assertThat(events(sim, Kind.EXPIRED)).isEmpty();
        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(events(sim, Kind.EXPIRED))
                .extracting(Event::at)
                .containsExactly(Instant.EPOCH.plusSeconds(8));
        assertThat(sim.steps().get("fetch").output()).isEqualTo("round 2");
        assertThat(events(sim, Kind.COMMITTED))
                .extracting(Event::at)
                .containsExactly(Instant.EPOCH.plusSeconds(13));
    }

    private static Workflow retryable() {
        return Workflow.builder("request", 1)
                .step(
                        Step.named("fetch", ctx -> StepResult.complete("round " + ctx.attempt()))
                                .retry(2, Duration.ZERO))
                .build();
    }

    @Test
    void onlyTheFastHedgeWinsEvenWhenBothResultsAreDeliveredTwice() {
        Workflow workflow =
                Workflow.builder("hedged", 1)
                        .step(
                                Step.named(
                                                "query",
                                                ctx ->
                                                        StepResult.complete(
                                                                ctx.attempt() + ":" + ctx.fence()))
                                        .speculateAfter(SECOND))
                        .build();
        Simulation sim =
                new Simulation(15, 2)
                        .latency(attempt -> attempt.speculative() ? SECOND : Duration.ofSeconds(5))
                        .duplicateAfter(Duration.ofMillis(100))
                        .start(workflow, "");

        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(sim.steps().get("query").output()).isEqualTo("1:2");
        assertThat(events(sim, Kind.COMMITTED))
                .extracting(Event::at)
                .containsExactly(Instant.EPOCH.plusSeconds(2));
        assertThat(events(sim, Kind.STALE))
                .extracting(event -> event.attempt().fence())
                .containsExactly(2L, 1L, 1L);
    }

    @Test
    void failedHedgeDoesNotUseAnotherRetryWhileItsSiblingIsLive() {
        Workflow workflow =
                Workflow.builder("slow", 1)
                        .step(
                                Step.named("query", ctx -> StepResult.complete("valid"))
                                        .speculateAfter(SECOND)
                                        .retry(1, Duration.ZERO))
                        .build();
        Simulation sim =
                new Simulation(1, 2)
                        .latency(attempt -> attempt.speculative() ? SECOND : Duration.ofSeconds(4))
                        .failWhen(Simulation.Attempt::speculative)
                        .start(workflow, "");

        assertThat(sim.advance(Duration.ofSeconds(2))).isEqualTo(RunStatus.RUNNING);
        assertThat(events(sim, Kind.FAILED))
                .extracting(event -> event.attempt().worker())
                .containsExactly(1);
        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(sim.steps().get("query").output()).isEqualTo("valid");
    }

    @Test
    void exhaustedBranchRevokesUnfinishedWorkAndRetriesCompensationWithItsOwnContext() {
        Workflow workflow =
                Workflow.builder("order", 1)
                        .step(
                                Step.named(
                                                "reserve",
                                                ctx -> {
                                                    ctx.save("forward");
                                                    return StepResult.routed("charge", ctx.input());
                                                })
                                        .compensate(ctx ->
                                                StepResult.complete(
                                                        "release:"
                                                                + ctx.outputs().get("reserve")
                                                                + ":"
                                                                + ctx.checkpoint()))
                                        .retry(2, SECOND))
                        .step(
                                Step.named(
                                                "pay",
                                                ctx -> {
                                                    throw new IllegalStateException("declined");
                                                })
                                        .when("reserve", "charge")
                                        .retry(1, Duration.ZERO))
                        .step(
                                Step.named("pickup", ctx -> StepResult.complete("unused"))
                                        .when("reserve", "pickup"))
                        .step(Step.named("slow", ctx -> StepResult.complete("too late")))
                        .build();
        Simulation sim =
                new Simulation(4, 2)
                        .latency(attempt ->
                                attempt.step().equals("slow") ? Duration.ofSeconds(10) : SECOND)
                        .failWhen(attempt -> attempt.compensating() && attempt.round() == 1)
                        .start(workflow, "123");

        assertThat(sim.run()).isEqualTo(RunStatus.COMPENSATED);
        assertThat(sim.steps().get("slow").status()).isEqualTo(StepStatus.CANCELLED);
        assertThat(sim.steps().get("pickup").status()).isEqualTo(StepStatus.SKIPPED);
        assertThat(sim.steps().get("pay").error()).contains("declined");
        assertThat(sim.steps().get("reserve").attempt()).isEqualTo(2);
        assertThat(events(sim, Kind.COMMITTED))
                .extracting(Event::detail)
                .containsExactly("123", "release:123:null");
        assertThat(events(sim, Kind.STALE))
                .extracting(event -> event.attempt().step())
                .containsExactly("slow");
    }

    @Test
    void duplicateFailuresCannotConsumeRetriesOrChangeTheBackoffSchedule() {
        Workflow workflow =
                Workflow.builder("flaky", 1)
                        .step(
                                Step.named("send", ctx -> StepResult.complete("sent"))
                                        .retry(3, SECOND))
                        .build();
        Simulation sim =
                new Simulation(19, 1)
                        .latency(attempt -> SECOND)
                        .failWhen(attempt -> attempt.round() < 3)
                        .duplicateAfter(Duration.ofMillis(1500))
                        .start(workflow, "");
        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(events(sim, Kind.STARTED))
                .extracting(Event::at)
                .containsExactly(
                        Instant.EPOCH, Instant.EPOCH.plusSeconds(2), Instant.EPOCH.plusSeconds(5));
        assertThat(events(sim, Kind.COMMITTED))
                .extracting(Event::at)
                .containsExactly(Instant.EPOCH.plusSeconds(6));
        assertThat(events(sim, Kind.STALE))
                .extracting(event -> event.attempt().round())
                .containsExactly(1, 2, 3);
    }

    @Test
    void aBriefPartitionAfterSeveralHeartbeatsDoesNotExpireALongRunningAction() {
        Simulation sim =
                new Simulation(8, 1)
                        .lease(Duration.ofSeconds(3))
                        .latency(attempt -> Duration.ofSeconds(5))
                        .partition(0, Duration.ofMillis(4500), SECOND)
                        .start(retryable(), "");
        assertThat(sim.run()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(sim.steps().get("fetch").output()).isEqualTo("round 1");
        assertThat(events(sim, Kind.COMMITTED))
                .extracting(Event::at)
                .containsExactly(Instant.EPOCH.plusMillis(5500));
    }

    @Test
    void sqlEffectsAreRejectedRatherThanCalledWithASyntheticConnectionOrSilentlyDropped() {
        SqlEffect write =
                connection -> {
                    throw new AssertionError("SQL requires PostgreSQL");
                };
        Workflow result =
                Workflow.builder("result", 1)
                        .step(
                                Step.named(
                                        "store",
                                        ctx -> StepResult.complete("ok").withEffect(write)))
                        .build();
        Workflow checkpoint =
                Workflow.builder("checkpoint", 1)
                        .step(
                                Step.named(
                                        "store",
                                        ctx -> {
                                            ctx.save("progress", write);
                                            return StepResult.complete("ok");
                                        }))
                        .build();
        for (Workflow workflow : List.of(result, checkpoint)) {
            Simulation sim = new Simulation(6, 1).start(workflow, "");
            assertThatThrownBy(sim::run)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("SQL");
        }
    }

    private static List<Event> events(Simulation sim, Kind kind) {
        return sim.history().stream().filter(event -> event.kind() == kind).toList();
    }
}
