package io.durque;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Pure orchestration over a consistent snapshot, shared by durable execution and simulation. */
public final class Planner {
    private Planner() {}

    /** The next run status and only the steps whose status must change. */
    public record Plan(RunStatus status, Map<String, StepStatus> changes) {
        public Plan {
            if (status == null || changes == null) {
                throw new IllegalArgumentException("status and changes are required");
            }
            changes =
                    changes.isEmpty()
                            ? Map.of()
                            : Collections.unmodifiableMap(new LinkedHashMap<>(changes));
        }
    }

    private static Plan forward(Workflow workflow, Map<String, StepView> steps) {
        var changes = new LinkedHashMap<String, StepStatus>();
        boolean done = true;
        for (Step step : workflow.steps().values()) {
            StepStatus status = steps.get(step.name()).status();
            if (status == StepStatus.WAITING) {
                status = resolve(step, steps, changes);
                if (status != StepStatus.WAITING) {
                    changes.put(step.name(), status);
                }
            }
            done &= status == StepStatus.SUCCEEDED || status == StepStatus.SKIPPED;
        }
        return new Plan(done ? RunStatus.SUCCEEDED : RunStatus.RUNNING, changes);
    }

    private static StepStatus resolve(
            Step step, Map<String, StepView> steps, Map<String, StepStatus> changes) {
        boolean reachable = step.dependencies().isEmpty();
        boolean matches = true;
        for (String name : step.dependencies()) {
            StepView predecessor = steps.get(name);
            // Earlier nodes in topological order may already have been skipped in this plan.
            StepStatus status = changes.getOrDefault(name, predecessor.status());
            if (status != StepStatus.SUCCEEDED && status != StepStatus.SKIPPED) {
                return StepStatus.WAITING;
            }
            reachable |= status == StepStatus.SUCCEEDED;
            String condition = step.conditions().get(name);
            if (condition != null
                    && (status != StepStatus.SUCCEEDED || !condition.equals(predecessor.route()))) {
                matches = false;
            }
        }
        return reachable && matches ? StepStatus.READY : StepStatus.SKIPPED;
    }
}
