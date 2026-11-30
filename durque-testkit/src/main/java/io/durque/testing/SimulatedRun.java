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

    SimulatedRun(Simulation simulation, UUID id, Workflow workflow, String input) {
        this.simulation = simulation;
        this.id = id;
        this.workflow = workflow;
        this.input = input;
        steps = HashMap.newHashMap(workflow.steps().size());
        for (String name : workflow.steps().keySet()) {
            steps.put(
                    name, new StepView(name, StepStatus.WAITING, 0, null, null, null, null, null));
        }
        simulation.record(Kind.RUN_STATUS, null, status.name());
        plan();
    }

    RunStatus status() {
        return status;
    }

    Map<String, StepView> snapshot() {
        return Map.copyOf(steps);
    }

    private void plan() {
        var plan = Planner.advance(workflow, status, steps);
        if (status != plan.status()) {
            status = plan.status();
            simulation.record(Kind.RUN_STATUS, null, status.name());
        }
        for (var change : plan.changes().entrySet()) {
            String name = change.getKey();
            StepStatus next = change.getValue();
            var old = steps.get(name);
            Step step = workflow.step(name);
            if (next == StepStatus.READY || next == StepStatus.COMPENSATION_READY) {
                var delay = next == StepStatus.READY ? step.delay() : Duration.ZERO;
                update(old, next, 0, null, null, simulation.schedule(step, delay));
            } else {
                if (next == StepStatus.CANCELLED && old.status() != StepStatus.WAITING) {
                    simulation.revoke(step);
                }
                update(old, next, old.attempt(), old.checkpoint(), old.error(), null);
            }
        }
    }

    Attempt claim(Step step, long fence, int worker) {
        var old = steps.get(step.name());
        boolean hedge = old.status() == StepStatus.RUNNING;
        boolean undo = old.status() == StepStatus.COMPENSATION_READY;
        int round = hedge ? old.attempt() : old.attempt() + 1;
        if (!hedge) {
            var next = undo ? StepStatus.COMPENSATING : StepStatus.RUNNING;
            update(old, next, round, old.checkpoint(), null, null);
        }
        return new Attempt(step.name(), round, fence, worker, hedge, undo);
    }

    StepContext context(Step step, Attempt attempt, Checkpointer save) {
        var old = steps.get(step.name());
        int size = step.dependencies().size() + (attempt.compensating() ? 1 : 0);
        Map<String, String> outputs = size == 0 ? Map.of() : HashMap.newHashMap(size);
        for (String dependency : step.dependencies()) {
            String value = steps.get(dependency).output();
            if (value != null) {
                outputs.put(dependency, value);
            }
        }
        if (attempt.compensating()) {
            outputs.put(step.name(), old.output());
        }
        return new StepContext(
                id,
                "simulation",
                input,
                step.name(),
                attempt.round(),
                attempt.fence(),
                attempt.compensating(),
                outputs,
                old.checkpoint(),
                save);
    }

    void checkpoint(Attempt attempt, String progress) {
        String name = attempt.step();
        if (checkpoints.computeIfAbsent(name, key -> new HashSet<>()).add(progress)) {
            var old = steps.get(name);
            update(old, old.status(), old.attempt(), progress, null, null);
            simulation.record(Kind.CHECKPOINTED, attempt, progress);
        }
    }

    void commit(Attempt attempt, StepResult result) {
        String name = attempt.step();
        var old = steps.get(name);
        checkpoints.remove(name);
        if (attempt.compensating()) {
            update(old, StepStatus.COMPENSATED, old.attempt(), old.checkpoint(), null, null);
        } else {
            steps.put(
                    name,
                    new StepView(
                            name,
                            StepStatus.SUCCEEDED,
                            attempt.round(),
                            result.output(),
                            result.route(),
                            old.checkpoint(),
                            null,
                            null));
        }
        plan();
    }

    void fail(Step step, Attempt attempt, String reason) {
        var old = steps.get(step.name());
        boolean undo = attempt.compensating();
        if (attempt.round() < step.maxAttempts()) {
            Duration delay = step.backoff(attempt.round());
            var next = undo ? StepStatus.COMPENSATION_READY : StepStatus.READY;
            update(
                    old,
                    next,
                    old.attempt(),
                    old.checkpoint(),
                    reason,
                    simulation.schedule(step, delay));
            simulation.record(Kind.RETRY, attempt, delay.toString());
        } else {
            var next = undo ? StepStatus.COMPENSATION_FAILED : StepStatus.FAILED;
            update(old, next, old.attempt(), old.checkpoint(), reason, null);
            plan();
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
