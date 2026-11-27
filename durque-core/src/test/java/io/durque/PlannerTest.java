package io.durque;

import static io.durque.StepStatus.CANCELLED;
import static io.durque.StepStatus.COMPENSATED;
import static io.durque.StepStatus.COMPENSATING;
import static io.durque.StepStatus.COMPENSATION_FAILED;
import static io.durque.StepStatus.COMPENSATION_READY;
import static io.durque.StepStatus.FAILED;
import static io.durque.StepStatus.READY;
import static io.durque.StepStatus.RUNNING;
import static io.durque.StepStatus.SKIPPED;
import static io.durque.StepStatus.SUCCEEDED;
import static io.durque.StepStatus.WAITING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

class PlannerTest {
    private static final Action ACTION =
            context -> {
                throw new AssertionError("planning must never execute a handler");
            };

    @Test
    void schedulesAllRootsAndFansOutWithoutReschedulingActiveSteps() {
        Workflow workflow =
                Workflow.builder("fanout", 1)
                        .step(step("join").after("left", "right"))
                        .step(step("left").after("start"))
                        .step(step("right").after("start"))
                        .step(step("start"))
                        .step(step("independent"))
                        .build();
        var initial =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        state("join", WAITING),
                        state("left", WAITING),
                        state("right", WAITING),
                        state("independent", WAITING),
                        state("start", WAITING));
        assertThat(initial.status()).isEqualTo(RunStatus.RUNNING);
        assertThat(initial.changes()).isEqualTo(Map.of("independent", READY, "start", READY));
        assertThatThrownBy(() -> initial.changes().clear())
                .isInstanceOf(UnsupportedOperationException.class);

        var fanout =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        state("start", SUCCEEDED),
                        state("left", WAITING),
                        state("right", WAITING),
                        state("independent", RUNNING),
                        state("join", WAITING));
        assertThat(fanout.changes()).isEqualTo(Map.of("left", READY, "right", READY));
        var pending =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        state("start", SUCCEEDED),
                        state("left", SUCCEEDED),
                        state("right", RUNNING),
                        state("independent", READY),
                        state("join", WAITING));
        assertThat(pending.status()).isEqualTo(RunStatus.RUNNING);
        assertThat(pending.changes()).isEmpty();
        var joined =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        state("start", SUCCEEDED),
                        state("left", SUCCEEDED),
                        state("right", SUCCEEDED),
                        state("independent", READY),
                        state("join", WAITING));
        assertThat(joined.changes()).isEqualTo(Map.of("join", READY));
    }

    @Test
    void routeSkipsPropagateInOnePassAndUnconditionalJoinWaitsForTheLiveBranch() {
        Workflow workflow =
                Workflow.builder("delivery", 1)
                        .step(step("choose"))
                        .step(step("ship").when("choose", "ship"))
                        .step(step("pickup").when("choose", "pickup"))
                        .step(step("notify").after("pickup"))
                        .step(step("join").after("notify", "ship"))
                        .build();
        var branch =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        routed("choose", "ship"),
                        state("pickup", WAITING),
                        state("notify", WAITING),
                        state("ship", WAITING),
                        state("join", WAITING));
        assertThat(branch.status()).isEqualTo(RunStatus.RUNNING);
        assertThat(branch.changes())
                .isEqualTo(Map.of("ship", READY, "pickup", SKIPPED, "notify", SKIPPED));
        assertThat(branch.changes().keySet()).containsExactly("pickup", "notify", "ship");
        var joined =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        routed("choose", "ship"),
                        state("pickup", SKIPPED),
                        state("notify", SKIPPED),
                        state("ship", SUCCEEDED),
                        state("join", WAITING));
        assertThat(joined.changes()).isEqualTo(Map.of("join", READY));

        var skipped =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        state("choose", SUCCEEDED),
                        state("pickup", WAITING),
                        state("notify", WAITING),
                        state("ship", WAITING),
                        state("join", WAITING));
        assertThat(skipped.changes())
                .isEqualTo(
                        Map.of(
                                "ship", SKIPPED, "pickup", SKIPPED, "notify", SKIPPED, "join",
                                SKIPPED));
        assertThat(skipped.status()).isEqualTo(RunStatus.SUCCEEDED);
    }

    @Test
    void conditionalJoinRequiresEveryMatchAndDoesNotSkipBeforeAllInputsSettle() {
        Workflow workflow =
                Workflow.builder("consent", 1)
                        .step(step("first"))
                        .step(step("second").when("first", "yes"))
                        .step(step("third"))
                        .step(step("join").when("second", "accept").when("third", "approved"))
                        .build();
        var pending =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        routed("first", "yes"),
                        routed("second", "reject"),
                        state("third", RUNNING),
                        state("join", WAITING));
        assertThat(pending.changes()).isEmpty();
        var mismatch =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        routed("first", "yes"),
                        routed("second", "reject"),
                        routed("third", "approved"),
                        state("join", WAITING));
        assertThat(mismatch.changes()).isEqualTo(Map.of("join", SKIPPED));
        var missing =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        routed("first", "no"),
                        state("second", WAITING),
                        routed("third", "approved"),
                        state("join", WAITING));
        assertThat(missing.changes()).isEqualTo(Map.of("second", SKIPPED, "join", SKIPPED));
        var matching =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        routed("first", "yes"),
                        routed("second", "accept"),
                        routed("third", "approved"),
                        state("join", WAITING));
        assertThat(matching.changes()).isEqualTo(Map.of("join", READY));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3})
    void joinsWaitForEveryBranchAndRequireEveryConfiguredRoute(int conditional) {
        var join = step("join").after("left", "right");
        if ((conditional & 1) != 0) {
            join.when("left", "yes");
        }
        if ((conditional & 2) != 0) {
            join.when("right", "yes");
        }
        var workflow =
                Workflow.builder("gates", 1)
                        .step(step("a"))
                        .step(step("b"))
                        .step(step("left").when("a", "open"))
                        .step(step("right").when("b", "open"))
                        .step(join)
                        .step(step("tail").after("join"))
                        .build();
        for (var left : branchStates("left")) {
            for (var right : branchStates("right")) {
                var branches = List.of(left, right);
                var result =
                        plan(
                                workflow,
                                RunStatus.RUNNING,
                                gate("a", left),
                                gate("b", right),
                                left,
                                right,
                                state("join", WAITING),
                                state("tail", WAITING));
                var expected = new LinkedHashMap<String, StepStatus>();
                // WAITING here means its gate just closed; it settles exactly like a prior skip.
                branches.stream()
                        .filter(s -> s.status() == WAITING)
                        .forEach(s -> expected.put(s.name(), SKIPPED));
                if (branches.stream()
                        .noneMatch(s -> s.status() == READY || s.status() == RUNNING)) {
                    boolean live = branches.stream().anyMatch(s -> s.status() == SUCCEEDED);
                    boolean allowed =
                            ((conditional & 1) == 0 || "yes".equals(left.route()))
                                    && ((conditional & 2) == 0 || "yes".equals(right.route()));
                    expected.put("join", live && allowed ? READY : SKIPPED);
                    if (expected.get("join") == SKIPPED) {
                        expected.put("tail", SKIPPED);
                    }
                }
                assertThat(result.changes())
                        .as("branches %s", branches)
                        .containsExactlyEntriesOf(expected);
                assertThat(result.status())
                        .isEqualTo(
                                expected.containsKey("tail")
                                        ? RunStatus.SUCCEEDED
                                        : RunStatus.RUNNING);
            }
        }
    }

    private static List<StepView> branchStates(String name) {
        return List.of(
                state(name, WAITING),
                state(name, SKIPPED),
                state(name, READY),
                state(name, RUNNING),
                routed(name, null),
                routed(name, "yes"),
                routed(name, "no"));
    }

    private static StepView gate(String name, StepView branch) {
        return routed(
                name, branch.status() == WAITING || branch.status() == SKIPPED ? "closed" : "open");
    }

    @Test
    void failureCancelsEveryUnfinishedStepAndSchedulesOnlyTheLastEligibleSuccess() {
        Workflow workflow =
                Workflow.builder("order", 1)
                        .step(step("reserve").compensate(ACTION))
                        .step(step("charge").after("reserve").compensate(ACTION))
                        .step(step("audit").after("charge"))
                        .step(step("deliver").after("audit").compensate(ACTION))
                        .step(step("receipt").after("deliver"))
                        .step(step("archive"))
                        .step(step("index").compensate(ACTION))
                        .build();
        var failed =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        state("reserve", SUCCEEDED),
                        state("deliver", FAILED),
                        state("receipt", WAITING),
                        state("charge", SUCCEEDED),
                        state("archive", READY),
                        state("index", RUNNING),
                        state("audit", SUCCEEDED));
        assertThat(failed.status()).isEqualTo(RunStatus.COMPENSATING);
        assertThat(failed.changes())
                .isEqualTo(
                        Map.of(
                                "receipt",
                                CANCELLED,
                                "archive",
                                CANCELLED,
                                "index",
                                CANCELLED,
                                "charge",
                                COMPENSATION_READY));
    }

    @Test
    void sagaWaitsForRetriesAndActiveCompensationThenUnwindsOrStopsOnFailure() {
        Workflow workflow =
                Workflow.builder("saga", 1)
                        .step(step("charge").after("reserve").compensate(ACTION))
                        .step(step("reserve").compensate(ACTION))
                        .step(step("deliver").after("charge"))
                        .build();
        for (StepStatus active : new StepStatus[] {COMPENSATION_READY, COMPENSATING}) {
            var waiting =
                    plan(
                            workflow,
                            RunStatus.COMPENSATING,
                            state("charge", active),
                            state("reserve", SUCCEEDED),
                            state("deliver", FAILED));
            assertThat(waiting.status()).isEqualTo(RunStatus.COMPENSATING);
            assertThat(waiting.changes()).isEmpty();
        }
        var next =
                plan(
                        workflow,
                        RunStatus.COMPENSATING,
                        state("charge", COMPENSATED),
                        state("reserve", SUCCEEDED),
                        state("deliver", FAILED));
        assertThat(next.status()).isEqualTo(RunStatus.COMPENSATING);
        assertThat(next.changes()).isEqualTo(Map.of("reserve", COMPENSATION_READY));
        var done =
                plan(
                        workflow,
                        RunStatus.COMPENSATING,
                        state("charge", COMPENSATED),
                        state("reserve", COMPENSATED),
                        state("deliver", FAILED));
        assertThat(done.status()).isEqualTo(RunStatus.COMPENSATED);
        assertThat(done.changes()).isEmpty();
        var failed =
                plan(
                        workflow,
                        RunStatus.COMPENSATING,
                        state("charge", COMPENSATION_FAILED),
                        state("reserve", SUCCEEDED),
                        state("deliver", FAILED));
        assertThat(failed.status()).isEqualTo(RunStatus.COMPENSATION_FAILED);
        assertThat(failed.changes()).isEmpty();
    }

    @Test
    void neverCompensatesInheritedSuccessesOrPartialCheckpointEffects() {
        Workflow workflow =
                Workflow.builder("fork", 1)
                        .step(step("reserve").compensate(ACTION))
                        .step(step("pack").after("reserve"))
                        .step(step("ship").after("pack").compensate(ACTION))
                        .step(step("notify").after("ship"))
                        .build();
        var inherited = new StepView("reserve", SUCCEEDED, 0, "parent", null, null, null, null);
        var partial = new StepView("ship", FAILED, 1, null, null, "saved", "error", null);
        var failed =
                plan(
                        workflow,
                        RunStatus.RUNNING,
                        inherited,
                        state("pack", SUCCEEDED),
                        partial,
                        state("notify", WAITING));
        assertThat(failed.status()).isEqualTo(RunStatus.FAILED);
        assertThat(failed.changes()).isEqualTo(Map.of("notify", CANCELLED));
    }

    @ParameterizedTest
    @EnumSource(
            value = RunStatus.class,
            names = {"RUNNING", "COMPENSATING"})
    void lateFailureDiscardsForwardWorkAndUnwindsOnlyOwnedEffectsInReverseOrder(RunStatus status) {
        var workflow =
                Workflow.builder("undo", 1)
                        .step(step("a"))
                        .step(step("reserve").compensate(ACTION))
                        .step(step("charge").after("reserve").compensate(ACTION))
                        .step(step("unmanaged"))
                        .step(step("z"))
                        .build();
        for (var reserve : undoStates("reserve")) {
            for (var charge : undoStates("charge")) {
                var reverse = List.of(charge, reserve);
                var result =
                        plan(
                                workflow,
                                status,
                                state("a", WAITING),
                                reserve,
                                charge,
                                state("unmanaged", SUCCEEDED),
                                state("z", FAILED));
                if (reverse.stream().anyMatch(s -> s.status() == COMPENSATION_FAILED)) {
                    assertThat(result)
                            .isEqualTo(new Planner.Plan(RunStatus.COMPENSATION_FAILED, Map.of()));
                    continue;
                }
                boolean busy =
                        reverse.stream()
                                .anyMatch(s ->
                                        s.status() == COMPENSATION_READY
                                                || s.status() == COMPENSATING);
                var eligible =
                        reverse.stream()
                                .filter(s -> s.status() == SUCCEEDED && s.attempt() > 0)
                                .findFirst();
                var expected = new LinkedHashMap<String, StepStatus>();
                expected.put("a", CANCELLED);
                if (!busy) {
                    eligible.ifPresent(s -> expected.put(s.name(), COMPENSATION_READY));
                }
                assertThat(result.changes())
                        .as("reverse order %s", reverse)
                        .containsExactlyEntriesOf(expected);
                RunStatus exhausted =
                        status == RunStatus.RUNNING ? RunStatus.FAILED : RunStatus.COMPENSATED;
                assertThat(result.status())
                        .isEqualTo(
                                busy || eligible.isPresent() ? RunStatus.COMPENSATING : exhausted);
            }
        }
    }

    private static List<StepView> undoStates(String name) {
        return List.of(
                state(name, SUCCEEDED),
                new StepView(name, SUCCEEDED, 0, "parent", null, null, null, null),
                state(name, COMPENSATED),
                state(name, COMPENSATION_READY),
                state(name, COMPENSATING),
                state(name, COMPENSATION_FAILED));
    }

    @Test
    void publicPlansSnapshotCallerMapsAtEverySizeAndKeepEncounterOrder() {
        var source = new LinkedHashMap<String, StepStatus>();
        for (StepStatus status : StepStatus.values()) {
            var plan = new Planner.Plan(RunStatus.RUNNING, source);
            var expected = new LinkedHashMap<>(source);
            source.put(status.name(), status);
            assertThat(plan.changes()).containsExactlyEntriesOf(expected);
            assertThatThrownBy(() -> plan.changes().put("late", READY))
                    .isInstanceOf(UnsupportedOperationException.class);
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = RunStatus.class,
            names = {"SUCCEEDED", "FAILED", "COMPENSATED", "COMPENSATION_FAILED"})
    void terminalRunsNeverScheduleAnyWork(RunStatus status) {
        Workflow workflow =
                Workflow.builder("done", 1).step(step("job").compensate(ACTION)).build();
        var result = plan(workflow, status, state("job", SUCCEEDED));
        assertThat(result.status()).isEqualTo(status);
        assertThat(result.changes()).isEmpty();
    }

    @Test
    void rejectsIncompleteOrMismatchedSnapshotsRatherThanAdvancingTheWrongRun() {
        Workflow workflow = Workflow.builder("job", 1).step(step("send")).build();
        assertThatIllegalArgumentException()
                .isThrownBy(() -> Planner.advance(workflow, RunStatus.RUNNING, Map.of()));
        assertThatIllegalArgumentException()
                .isThrownBy(() ->
                        Planner.advance(
                                workflow,
                                RunStatus.RUNNING,
                                Map.of("send", state("other", SUCCEEDED))));
        var pair = Workflow.builder("pair", 1).step(step("a")).step(step("b")).build();
        for (RunStatus status : List.of(RunStatus.RUNNING, RunStatus.COMPENSATING)) {
            assertThatIllegalArgumentException()
                    .isThrownBy(() ->
                            Planner.advance(
                                    pair,
                                    status,
                                    Map.of(
                                            "a",
                                            state("a", FAILED),
                                            "b",
                                            state("other", SUCCEEDED))));
        }
    }

    private static Step.Builder step(String name) {
        return Step.named(name, ACTION);
    }

    private static Planner.Plan plan(Workflow workflow, RunStatus status, StepView... views) {
        return Planner.advance(
                workflow,
                status,
                Arrays.stream(views)
                        .collect(
                                Collectors.toUnmodifiableMap(StepView::name, Function.identity())));
    }

    private static StepView routed(String name, String route) {
        return new StepView(name, SUCCEEDED, 1, "output", route, null, null, null);
    }

    private static StepView state(String name, StepStatus status) {
        if (status == SUCCEEDED) {
            return routed(name, null);
        }
        int attempt =
                switch (status) {
                    case WAITING, READY, SKIPPED, COMPENSATION_READY -> 0;
                    default -> 1;
                };
        Instant due = status == READY || status == COMPENSATION_READY ? Instant.EPOCH : null;
        return new StepView(name, status, attempt, null, null, null, null, due);
    }
}
