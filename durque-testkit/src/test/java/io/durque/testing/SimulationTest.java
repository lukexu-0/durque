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

    private static Workflow retryable() {
        return Workflow.builder("request", 1)
                .step(
                        Step.named("fetch", ctx -> StepResult.complete("round " + ctx.attempt()))
                                .retry(2, Duration.ZERO))
                .build();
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
