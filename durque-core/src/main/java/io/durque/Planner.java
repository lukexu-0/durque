package io.durque;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Pure orchestration over a consistent snapshot, shared by durable execution and simulation. */
public final class Planner {
    private Planner() {}

    private static final Plan[] UNCHANGED =
            Arrays.stream(RunStatus.values())
                    .map(status -> new Plan(status, Map.of()))
                    .toArray(Plan[]::new);

    // Only the planner owns these maps. Publishing a plan transfers ownership permanently.
    private static final class Changes extends LinkedHashMap<String, StepStatus> {
        private static final long serialVersionUID = 1L;
    }

    /** The next run status and only the steps whose status must change. */
    public record Plan(RunStatus status, Map<String, StepStatus> changes) {
        public Plan {
            if (status == null || changes == null) {
                throw new IllegalArgumentException("status and changes are required");
            }
            changes =
                    changes.isEmpty()
                            ? Map.of()
                            : Collections.unmodifiableMap(
                                    changes instanceof Changes
                                            ? changes
                                            : new LinkedHashMap<>(changes));
        }
    }

    /** Advance after recording an attempt's outcome, or from an initial all-waiting snapshot. */
    public static Plan advance(Workflow workflow, RunStatus status, Map<String, StepView> steps) {
        if (workflow == null || status == null || steps == null) {
            throw new IllegalArgumentException("workflow, status and steps are required");
        }
        if (status.terminal()) {
            return UNCHANGED[status.ordinal()];
        }
        if (steps.size() != workflow.steps().size()) {
            throw new IllegalArgumentException("snapshot does not match workflow");
        }
        Changes changes = null;
        boolean compensating = status == RunStatus.COMPENSATING;
        boolean done = true;
        for (Step step : workflow.steps().values()) {
            String name = step.name();
            StepView view = steps.get(name);
            if (view == null || !name.equals(view.name())) {
                throw new IllegalArgumentException("missing or mismatched step: " + name);
            }
            StepStatus current = view.status();
            compensating |= current == StepStatus.FAILED;
            // Even when unwinding, every view must still pass validation.
            if (!compensating && current == StepStatus.WAITING) {
                current = resolve(step.inputs, steps, changes);
                if (current != StepStatus.WAITING) {
                    if (changes == null) {
                        changes = new Changes();
                    }
                    changes.put(name, current);
                }
            }
            done &= current == StepStatus.SUCCEEDED || current == StepStatus.SKIPPED;
        }
        if (compensating) {
            return compensate(workflow, status, steps);
        }
        RunStatus next = done ? RunStatus.SUCCEEDED : RunStatus.RUNNING;
        return changes == null ? UNCHANGED[next.ordinal()] : new Plan(next, changes);
    }

    private static StepStatus resolve(
            List<Step.Input> inputs, Map<String, StepView> steps, Changes changes) {
        boolean reachable = inputs.isEmpty();
        boolean matches = true;
        for (int i = 0; i < inputs.size(); i++) {
            var input = inputs.get(i);
            StepView predecessor = steps.get(input.name());
            StepStatus status = predecessor.status();
            // Only a skip can settle a waiting predecessor in this same pass.
            if (status == StepStatus.WAITING && changes != null) {
                status = changes.get(input.name());
            }
            if (status != StepStatus.SUCCEEDED && status != StepStatus.SKIPPED) {
                return StepStatus.WAITING;
            }
            reachable |= status == StepStatus.SUCCEEDED;
            if (input.route() != null
                    && (status != StepStatus.SUCCEEDED
                            || !input.route().equals(predecessor.route()))) {
                matches = false;
            }
        }
        return reachable && matches ? StepStatus.READY : StepStatus.SKIPPED;
    }

    private static Plan compensate(
            Workflow workflow, RunStatus status, Map<String, StepView> steps) {
        var changes = new Changes();
        boolean active = false;
        String next = null;
        for (Step step : workflow.steps().values()) {
            StepView view = steps.get(step.name());
            switch (view.status()) {
                case WAITING, READY, RUNNING -> changes.put(step.name(), StepStatus.CANCELLED);
                case COMPENSATION_FAILED -> {
                    return UNCHANGED[RunStatus.COMPENSATION_FAILED.ordinal()];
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
