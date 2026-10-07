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

    /** Advance after recording an attempt's outcome, or from an initial all-waiting snapshot. */
    public static Plan advance(Workflow workflow, RunStatus status, Map<String, StepView> steps) {
        if (workflow == null || status == null || steps == null) {
            throw new IllegalArgumentException("workflow, status and steps are required");
        }
        if (status.terminal()) {
            return new Plan(status, Map.of());
        }
        if (steps.size() != workflow.steps().size()) {
            throw new IllegalArgumentException("snapshot does not match workflow");
        }
        boolean failed = false;
        for (String name : workflow.steps().keySet()) {
            StepView view = steps.get(name);
            if (view == null || !name.equals(view.name())) {
                throw new IllegalArgumentException("missing or mismatched step: " + name);
            }
            failed |= view.status() == StepStatus.FAILED;
        }
        if (failed || status == RunStatus.COMPENSATING) {
            return compensate(workflow, status, steps);
        }
        return forward(workflow, steps);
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

    private static Plan compensate(
            Workflow workflow, RunStatus status, Map<String, StepView> steps) {
        var changes = new LinkedHashMap<String, StepStatus>();
        boolean active = false;
        String next = null;
        for (Step step : workflow.steps().values()) {
            StepView view = steps.get(step.name());
            switch (view.status()) {
                case WAITING, READY, RUNNING -> changes.put(step.name(), StepStatus.CANCELLED);
                case COMPENSATION_FAILED -> {
                    return new Plan(RunStatus.COMPENSATION_FAILED, Map.of());
                }
                case COMPENSATION_READY, COMPENSATING -> active = true;
                case SUCCEEDED -> {
                    // The last eligible step is first in reverse topological order. A fork
                    // inherits successes at attempt zero; their effects belong to its parent.
                    if (view.attempt() > 0 && step.compensation() != null) {
                        next = step.name();
                    }
                }
                case SKIPPED, FAILED, CANCELLED, COMPENSATED -> {}
            }
        }
        if (!active && next == null) {
            return new Plan(
                    status == RunStatus.COMPENSATING ? RunStatus.COMPENSATED : RunStatus.FAILED,
                    changes);
        }
        if (!active) {
            changes.put(next, StepStatus.COMPENSATION_READY);
        }
        return new Plan(RunStatus.COMPENSATING, changes);
    }
}
