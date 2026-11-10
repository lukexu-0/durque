package io.durque.benchmarks;

import static io.durque.StepStatus.READY;
import static io.durque.StepStatus.SKIPPED;
import static io.durque.StepStatus.SUCCEEDED;
import static io.durque.StepStatus.WAITING;

import io.durque.Planner;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Workflow;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

/** One planning decision on a fixed run snapshot, excluding graph construction and persistence. */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.SampleTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(2)
public class PlannerBenchmark {
    @Param({"8", "64", "256"})
    public int width;

    private Workflow workflow;
    private Map<String, StepView> routed;
    private Map<String, StepView> settled;

    @Setup
    public void prepare() {
        var graph =
                Workflow.builder("fulfillment", 1)
                        .step(
                                Step.named(
                                        "route",
                                        context -> StepResult.routed("ship", context.input())));
        routed = new LinkedHashMap<>();
        settled = new LinkedHashMap<>();
        var route = new StepView("route", SUCCEEDED, 1, "order", "ship", null, null, null);
        routed.put("route", route);
        settled.put("route", route);

        var branches = new String[width];
        var expected = new LinkedHashMap<String, StepStatus>();
        for (int i = 0; i < width; i++) {
            String name = "line" + i;
            branches[i] = name;
            boolean ships = i % 2 == 0;
            graph.step(
                    Step.named(name, context -> StepResult.complete(name))
                            .when("route", ships ? "ship" : "pickup"));
            routed.put(name, waiting(name));
            settled.put(
                    name,
                    ships
                            ? new StepView(name, SUCCEEDED, 1, name, null, null, null, null)
                            : new StepView(name, SKIPPED, 0, null, null, null, null, null));
            expected.put(name, ships ? READY : SKIPPED);
        }
        workflow =
                graph.step(
                                Step.named("join", context -> StepResult.complete("done"))
                                        .after(branches))
                        .build();
        routed.put("join", waiting("join"));
        settled.put("join", waiting("join"));

        // Reject invalid fixtures before collecting samples, not on the measured path.
        if (!fanOut().equals(new Planner.Plan(RunStatus.RUNNING, expected))
                || !fanIn().equals(new Planner.Plan(RunStatus.RUNNING, Map.of("join", READY)))) {
            throw new IllegalStateException("Unexpected branch or join decision");
        }
    }

    private static StepView waiting(String name) {
        return new StepView(name, WAITING, 0, null, null, null, null, null);
    }

    @Benchmark
    public Planner.Plan fanOut() {
        return Planner.advance(workflow, RunStatus.RUNNING, routed);
    }

    @Benchmark
    public Planner.Plan fanIn() {
        return Planner.advance(workflow, RunStatus.RUNNING, settled);
    }
}
