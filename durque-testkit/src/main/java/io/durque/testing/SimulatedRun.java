package io.durque.testing;

import io.durque.Checkpointer;
import io.durque.Planner;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Workflow;
import io.durque.testing.Simulation.Attempt;
import io.durque.testing.Simulation.Kind;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/** One logical snapshot. Only the winning lease or the last failure settles a round. */
final class SimulatedRun {
    private final Simulation simulation;
    private final UUID id;
    private final Workflow workflow;
    private final String input;
    private final Map<String, StepView> steps;
    private final Map<String, Set<String>> checkpoints = new HashMap<>();
    private RunStatus status = RunStatus.RUNNING;

    RunStatus status() {
        return status;
    }

    Map<String, StepView> snapshot() {
        return Map.copyOf(steps);
    }

    void checkpoint(Attempt attempt, String progress) {
        String name = attempt.step();
        if (checkpoints.computeIfAbsent(name, key -> new HashSet<>()).add(progress)) {
            var old = steps.get(name);
            update(old, old.status(), old.attempt(), progress, null, null);
            simulation.record(Kind.CHECKPOINTED, attempt, progress);
        }
    }

    private void update(
            StepView old, StepStatus next, int round, String progress, String error, Instant due) {
        String name = old.name();
        steps.put(
                name,
                new StepView(name, next, round, old.output(), old.route(), progress, error, due));
    }
}
