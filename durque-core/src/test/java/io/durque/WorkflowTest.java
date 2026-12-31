package io.durque;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class WorkflowTest {
    private static final Action RUN = context -> StepResult.complete("ok");

    @Test
    void snapshotsDefinitionsAndResolvesForwardReferencesInTopologicalOrder() {
        var finish = Step.named("finish", RUN).after("ship").when("reserve", "ok");
        var builder =
                Workflow.builder("Order.v2-fast", 2)
                        .step(finish)
                        .step(Step.named("ship", RUN).after("reserve"))
                        .step(Step.named("reserve", RUN));
        finish.cost(75).when("another", "ok");
        Workflow workflow = builder.build();
        builder.step(Step.named("another", RUN));

        assertThat(workflow.steps().keySet()).containsExactly("reserve", "ship", "finish");
        Step snapshot = workflow.step("finish");
        assertThat(snapshot.cost()).isOne();
        assertThat(snapshot.dependencies()).containsExactly("reserve", "ship");
        assertThat(snapshot.conditions())
                .containsOnlyKeys("reserve")
                .containsEntry("reserve", "ok");
        assertThatThrownBy(() -> workflow.steps().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> snapshot.dependencies().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> snapshot.conditions().clear())
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatIllegalArgumentException().isThrownBy(() -> workflow.step("another"));
    }

    @Test
    void rejectsEmptyDuplicateMissingAndCyclicDefinitions() {
        assertThatIllegalArgumentException().isThrownBy(() -> Workflow.builder("test", 1).build());
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Workflow.builder("test", 1)
                                .step(Step.named("a", RUN))
                                .step(Step.named("a", RUN))
                                .build());
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Workflow.builder("test", 1)
                                .step(Step.named("a", RUN).when("missing", "yes"))
                                .build());
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Workflow.builder("test", 1).step(Step.named("a", RUN).after("a")).build());
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Workflow.builder("test", 1)
                                .step(Step.named("independent", RUN))
                                .step(Step.named("a", RUN).after("b"))
                                .step(Step.named("b", RUN).when("c", "go"))
                                .step(Step.named("c", RUN).after("a"))
                                .build());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", " ", "1step", "_root", "bad/name", "bad name", "é"})
    void validatesNamesAtEveryGraphBoundary(String name) {
        assertThatIllegalArgumentException().isThrownBy(() -> Workflow.builder(name, 1));
        assertThatIllegalArgumentException().isThrownBy(() -> Step.named(name, RUN));
        assertThatIllegalArgumentException().isThrownBy(() -> Step.named("a", RUN).after(name));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> Step.named("a", RUN).when(name, "yes"));
        assertThatIllegalArgumentException().isThrownBy(() -> Step.named("a", RUN).bucket(name));
    }

    @Test
    void enforcesNameLengthAndExplicitVersionMetadata() {
        String limit = "a".repeat(128);
        var workflow = Workflow.builder(limit, 1).step(Step.named(limit, RUN)).build();
        assertThat(workflow.step(limit).name()).isEqualTo(limit);
        assertThatIllegalArgumentException().isThrownBy(() -> Workflow.builder(limit + "a", 1));
        assertThatIllegalArgumentException().isThrownBy(() -> Workflow.builder("order", 0));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> Workflow.builder("order", 1).revision("\t"));
    }

    @Test
    void declarationOrderAndHandlerIdentityDoNotAffectTheVersion() {
        var first =
                Workflow.builder("order", 2)
                        .revision("build-8")
                        .step(Step.named("join", RUN).when("z", "accept").after("a"))
                        .step(Step.named("z", RUN))
                        .step(Step.named("a", RUN))
                        .build();
        var second =
                Workflow.builder("order", 2)
                        .revision("build-8")
                        .step(Step.named("a", context -> StepResult.complete("new code")))
                        .step(Step.named("z", RUN))
                        .step(Step.named("join", RUN).after("a", "z").when("z", "accept"))
                        .build();

        assertThat(first.steps().keySet()).containsExactly("a", "z", "join");
        assertThat(second.steps().keySet()).containsExactly("a", "z", "join");
        assertThat(first.fingerprint()).matches("[0-9a-f]{64}").isEqualTo(second.fingerprint());
    }

    @Test
    void graphIdentityAndSnapshotsIgnoreDependencyDeclarationOrderAndBuilderReuse() {
        var names = List.of("x", "y", "z");
        for (int count = 0; count <= names.size(); count++) {
            var inputs = new ArrayList<>(names.subList(0, count));
            var canonical = withInputs(inputs);
            for (int permutation = 0; permutation < 6; permutation++) {
                Collections.rotate(inputs, 1);
                if (permutation == 3) {
                    Collections.reverse(inputs);
                }
                var graph = withInputs(inputs);
                assertThat(graph.fingerprint()).isEqualTo(canonical.fingerprint());
                var join = graph.step("join");
                assertThat(join.dependencies()).containsExactlyElementsOf(names.subList(0, count));
                assertThat(join.conditions().keySet())
                        .containsExactlyElementsOf(join.dependencies());
                assertThatThrownBy(() -> join.conditions().put("extra", "route"))
                        .isInstanceOf(UnsupportedOperationException.class);
                assertThatThrownBy(() -> join.dependencies().add("extra"))
                        .isInstanceOf(UnsupportedOperationException.class);
            }
        }
    }

    private static Workflow withInputs(List<String> inputs) {
        var graph = Workflow.builder("ordered", 1);
        var join = Step.named("join", RUN);
        for (String name : inputs) {
            graph.step(Step.named(name, RUN));
            join.when(name, "route-" + name).after(name);
        }
        graph.step(join);
        join.when("extra", "route").cost(2);
        return graph.build();
    }

    @Test
    void everyDeclarativeExecutionChangeIdentifiesAnIncompatibleWorker() {
        String baseline = fingerprint(Step.named("book", RUN));
        assertThat(baseline)
                .isNotIn(
                        fingerprint(Step.named("book", RUN).after("check")),
                        fingerprint(Step.named("book", RUN).compensate(RUN)),
                        fingerprint(Step.named("book", RUN).retry(4, Duration.ofSeconds(1))),
                        fingerprint(Step.named("book", RUN).retry(3, Duration.ZERO)),
                        fingerprint(Step.named("book", RUN).delay(Duration.ofMillis(1))),
                        fingerprint(Step.named("book", RUN).speculateAfter(Duration.ofSeconds(1))),
                        fingerprint(Step.named("book", RUN).bucket("api")),
                        fingerprint(Step.named("book", RUN).cost(2)),
                        workflow(1)
                                .revision("handler-change")
                                .step(Step.named("book", RUN))
                                .build()
                                .fingerprint(),
                        workflow(2).step(Step.named("book", RUN)).build().fingerprint());
        assertThat(fingerprint(Step.named("book", RUN).when("check", "ok")))
                .isNotEqualTo(fingerprint(Step.named("book", RUN).when("check", "no")))
                .isNotEqualTo(fingerprint(Step.named("book", RUN).after("check")));
    }

    @Test
    void localCheckpointLayoutsCannotBeSubstitutedOrHedged() {
        LocalChain.Stage strip = String::strip;
        var pair = LocalChain.of(List.of(strip, strip));
        var triple = LocalChain.of(List.of(strip, strip, strip));
        assertThat(fingerprint(Step.named("book", pair)))
                .isNotIn(
                        fingerprint(Step.named("book", triple)),
                        fingerprint(Step.named("book", RUN)));
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        fingerprint(
                                Step.named("book", pair).speculateAfter(Duration.ofSeconds(1))));
        assertThatIllegalArgumentException().isThrownBy(() -> LocalChain.of(List.of()));
    }

    private static String fingerprint(Step.Builder step) {
        return workflow(1).step(step).build().fingerprint();
    }

    private static Workflow.Builder workflow(int version) {
        return Workflow.builder("travel", version).step(Step.named("check", RUN));
    }
}
