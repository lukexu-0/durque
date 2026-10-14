package io.durque.testing;

import static io.durque.testing.Timeline.Phase.DISPATCH;
import static io.durque.testing.Timeline.Phase.LINK;
import static io.durque.testing.Timeline.Phase.RECONCILE;
import static io.durque.testing.Timeline.Phase.WORK;

import io.durque.Action;
import io.durque.Planner;
import io.durque.RunStatus;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Workflow;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Single-threaded, single-run simulation. Configure the workers, start a workflow, then advance
 * virtual time or drain the schedule. Pass {@link #clock()} to time-dependent handlers. Replay
 * requires the same seed, calls and deterministic handlers; no threads or wall clock are
 * controlled.
 *
 * <p>Actions and pure checkpoints run synchronously at claim. Their results race for commit after
 * the configured latency. The simulator models leases, not database transactions, tenant quotas or
 * token buckets. Any SQL effect other than {@link SqlEffect#NONE} is unsupported.
 */
public final class Simulation {
    public record Attempt(
            String step,
            int round,
            long fence,
            int worker,
            boolean speculative,
            boolean compensating) {}

    public enum Kind {
        STARTED,
        CHECKPOINTED,
        FINISHED,
        DEFERRED,
        COMMITTED,
        FAILED,
        EXPIRED,
        REVOKED,
        RETRY,
        STALE,
        DUPLICATE,
        CRASH,
        RESTART,
        PARTITION,
        HEAL,
        DATABASE_DOWN,
        DATABASE_UP,
        RUN_STATUS
    }

    /**
     * For infrastructure and run events, attempt is null and detail identifies the worker or
     * status.
     */
    public record Event(Instant at, Kind kind, Attempt attempt, String detail) {}

    private final Timeline time;
    private final UUID runId;
    private final Worker[] workers;
    private final List<Event> history = new ArrayList<>();
    private final Map<String, StepView> steps = new LinkedHashMap<>();
    private final Map<String, Set<String>> checkpoints = new HashMap<>();
    private final Map<String, Timeline.Ticket> timers = new HashMap<>();
    private final ArrayDeque<String> ready = new ArrayDeque<>();
    private final Set<Execution> active = new LinkedHashSet<>();
    private final List<Execution> delayedDuplicates = new ArrayList<>();
    private Timeline.Ticket dispatch;
    private boolean linkUpdatePending;
    private boolean driving;
    private long fence;
    private int outages;
    private Duration lease = Duration.ofSeconds(30);
    private Function<Attempt, Duration> latency = attempt -> Duration.ofMillis(1);
    private Predicate<Attempt> failures = attempt -> false;
    private Duration duplicateDelay;
    private Workflow workflow;
    private String input;
    private RunStatus status = RunStatus.RUNNING;

    /** Workers are numbered from zero; each can run one action at a time. */
    public Simulation(long seed, int workers) {
        if (workers < 1) {
            throw new IllegalArgumentException("At least one worker is required");
        }
        time = new Timeline(seed);
        runId = new UUID(0, seed);
        this.workers = new Worker[workers];
        for (int id = 0; id < workers; id++) {
            this.workers[id] = new Worker(id);
        }
    }

    public InstantSource clock() {
        return time;
    }

    public Map<String, StepView> steps() {
        return Map.copyOf(steps);
    }

    public List<Event> history() {
        return List.copyOf(history);
    }

    public Simulation lease(Duration duration) {
        configuring();
        if (duration.compareTo(Duration.ofMillis(3)) < 0) {
            throw new IllegalArgumentException("Lease must be at least 3ms");
        }
        lease = duration;
        return this;
    }

    /** Virtual time between invocation and result delivery, including failed actions. */
    public Simulation latency(Function<Attempt, Duration> duration) {
        configuring();
        latency = Objects.requireNonNull(duration);
        return this;
    }

    /** Fail selected attempts instead of invoking their action. */
    public Simulation failWhen(Predicate<Attempt> predicate) {
        configuring();
        failures = Objects.requireNonNull(predicate);
        return this;
    }

    /** Replay each delivered result once, without invoking the action again. */
    public Simulation duplicateAfter(Duration delay) {
        configuring();
        duplicateDelay = nonnegative(delay);
        return this;
    }

    /**
     * Kill a worker, dropping its pending result. All fault offsets are relative to the current
     * time.
     */
    public Simulation crash(int worker, Duration after, Duration downtime) {
        Worker target = worker(worker);
        return fault(
                after,
                downtime,
                down -> {
                    target.crashes += down ? 1 : -1;
                    if (down && target.current != null) {
                        time.cancel(target.current.completion);
                        target.current = null;
                    }
                    if (down || target.crashes == 0) {
                        record(down ? Kind.CRASH : Kind.RESTART, null, Integer.toString(worker));
                    }
                });
    }

    /** Disconnect a worker. A finished action can deliver its result only after the link heals. */
    public Simulation partition(int worker, Duration after, Duration downtime) {
        Worker target = worker(worker);
        return fault(
                after,
                downtime,
                down -> {
                    target.partitions += down ? 1 : -1;
                    if (down || target.partitions == 0) {
                        record(down ? Kind.PARTITION : Kind.HEAL, null, Integer.toString(worker));
                    }
                });
    }

    /** Suspend claims, result writes, heartbeats and lease reconciliation on every worker. */
    public Simulation databaseDown(Duration after, Duration downtime) {
        return fault(
                after,
                downtime,
                down -> {
                    outages += down ? 1 : -1;
                    if (down || outages == 0) {
                        record(down ? Kind.DATABASE_DOWN : Kind.DATABASE_UP, null, null);
                    }
                });
    }

    public Simulation start(Workflow workflow, String input) {
        configuring();
        this.input = Objects.requireNonNull(input);
        this.workflow = Objects.requireNonNull(workflow);
        for (String name : workflow.steps().keySet()) {
            steps.put(
                    name, new StepView(name, StepStatus.WAITING, 0, null, null, null, null, null));
        }
        record(Kind.RUN_STATUS, null, status.name());
        plan();
        return this;
    }

    /** Process all events through the target instant, including events at the current instant. */
    public RunStatus advance(Duration elapsed) {
        return drive(time.instant().plus(nonnegative(elapsed)));
    }

    /** Drain all events, including late and duplicate deliveries after the run terminates. */
    public RunStatus run() {
        return drive(null);
    }

    private RunStatus drive(Instant until) {
        if (workflow == null) {
            throw new IllegalStateException("Start a workflow first");
        }
        if (driving) {
            throw new IllegalStateException("Cannot advance time from a callback");
        }
        driving = true;
        try {
            time.advance(until);
            return status;
        } finally {
            driving = false;
        }
    }

    private void configuring() {
        if (workflow != null) {
            throw new IllegalStateException("Simulation already started");
        }
    }

    private static Duration nonnegative(Duration duration) {
        if (duration.isNegative()) {
            throw new IllegalArgumentException("Duration must be nonnegative");
        }
        return duration;
    }

    private Worker worker(int id) {
        if (id < 0 || id >= workers.length) {
            throw new IllegalArgumentException("Unknown worker: " + id);
        }
        return workers[id];
    }

    private void record(Kind kind, Execution job, String detail) {
        history.add(new Event(time.instant(), kind, job == null ? null : job.attempt, detail));
    }

    private void plan() {
        Planner.Plan plan = Planner.advance(workflow, status, steps);
        if (status != plan.status()) {
            status = plan.status();
            record(Kind.RUN_STATUS, null, status.name());
        }
        for (var change : plan.changes().entrySet()) {
            String name = change.getKey();
            StepStatus next = change.getValue();
            StepView old = steps.get(name);
            if (next == StepStatus.READY || next == StepStatus.COMPENSATION_READY) {
                Duration delay =
                        next == StepStatus.READY ? workflow.step(name).delay() : Duration.ZERO;
                enqueue(old, next, null, delay);
            } else {
                if (next == StepStatus.CANCELLED) {
                    revoke(name);
                }
                steps.put(
                        name,
                        new StepView(
                                name,
                                next,
                                old.attempt(),
                                old.output(),
                                old.route(),
                                old.checkpoint(),
                                old.error(),
                                null));
            }
        }
    }

    private void enqueue(StepView old, StepStatus next, String error, Duration delay) {
        boolean retry = error != null;
        steps.put(
                old.name(),
                new StepView(
                        old.name(),
                        next,
                        retry ? old.attempt() : 0,
                        old.output(),
                        old.route(),
                        retry ? old.checkpoint() : null,
                        error,
                        time.instant().plus(delay)));
        schedule(old.name(), delay);
    }

    private void schedule(String name, Duration delay) {
        timers.put(
                name,
                time.schedule(
                        delay,
                        WORK,
                        () -> {
                            timers.remove(name);
                            ready.addLast(name);
                            wake();
                        }));
    }

    private void wake() {
        if (dispatch == null && outages == 0 && !ready.isEmpty()) {
            dispatch = time.schedule(Duration.ZERO, DISPATCH, this::dispatch);
        }
    }

    private void dispatch() {
        dispatch = null;
        for (Worker worker : workers) {
            if (ready.isEmpty() || outages != 0) {
                break;
            }
            if (worker.connected() && worker.current == null) {
                claim(worker, ready.removeFirst());
            }
        }
    }

    private void claim(Worker worker, String name) {
        StepView old = steps.get(name);
        Step step = workflow.step(name);
        boolean hedge = old.status() == StepStatus.RUNNING;
        boolean undo = old.status() == StepStatus.COMPENSATION_READY;
        int round = hedge ? old.attempt() : old.attempt() + 1;
        Attempt attempt = new Attempt(name, round, ++fence, worker.id, hedge, undo);
        if (!hedge) {
            StepStatus running = undo ? StepStatus.COMPENSATING : StepStatus.RUNNING;
            steps.put(
                    name,
                    new StepView(
                            name,
                            running,
                            round,
                            old.output(),
                            old.route(),
                            old.checkpoint(),
                            null,
                            null));
            if (!undo && step.speculateAfter() != null) {
                schedule(name, step.speculateAfter());
            }
        }
        Execution job = new Execution(worker, attempt);
        active.add(job);
        worker.current = job;
        record(Kind.STARTED, job, null);
        Duration delay = nonnegative(latency.apply(attempt));
        if (failures.test(attempt)) {
            job.error = "Injected failure";
        } else {
            job.invoke(step, old);
        }
        job.completion = time.schedule(delay, WORK, job::finish);
    }

    private void revoke(String name) {
        time.cancel(timers.remove(name));
        ready.remove(name);
        for (Iterator<Execution> it = active.iterator(); it.hasNext(); ) {
            Execution job = it.next();
            if (job.attempt.step().equals(name)) {
                it.remove();
                time.cancel(job.expiry);
                record(Kind.REVOKED, job, null);
            }
        }
    }

    private final class Execution {
        private final Worker worker;
        private final Attempt attempt;
        private Instant renewed = time.instant();
        private Timeline.Ticket expiry;
        private Timeline.Ticket completion;
        private StepResult result;
        private String error;

        Execution(Worker worker, Attempt attempt) {
            this.worker = worker;
            this.attempt = attempt;
        }

        void invoke(Step step, StepView old) {
            Map<String, String> outputs = new LinkedHashMap<>();
            for (String dependency : step.dependencies()) {
                String value = steps.get(dependency).output();
                if (value != null) {
                    outputs.put(dependency, value);
                }
            }
            if (attempt.compensating()) {
                outputs.put(step.name(), old.output());
            }
            Action action = attempt.compensating() ? step.compensation() : step.action();
            StepContext context =
                    new StepContext(
                            runId,
                            "simulation",
                            input,
                            step.name(),
                            attempt.round(),
                            attempt.fence(),
                            attempt.compensating(),
                            outputs,
                            old.checkpoint(),
                            this::checkpoint);
            try {
                result = Objects.requireNonNull(action.run(context), "Action returned null");
            } catch (UnsupportedEffect e) {
                throw e;
            } catch (Exception e) {
                error = e.toString();
            }
            if (result != null && result.effect() != SqlEffect.NONE) {
                throw new UnsupportedEffect();
            }
        }

        void checkpoint(String progress, SqlEffect effect) {
            if (worker.current != this
                    || !active.contains(this)
                    || result != null
                    || error != null) {
                throw new IllegalStateException("Checkpoint outside action invocation");
            }
            String name = attempt.step();
            if (workflow.step(name).speculateAfter() != null) {
                throw new IllegalStateException("Speculation and checkpoints cannot be combined");
            }
            if (effect != SqlEffect.NONE) {
                throw new UnsupportedEffect();
            }
            if (!checkpoints.computeIfAbsent(name, key -> new HashSet<>()).add(progress)) {
                return;
            }
            StepView old = steps.get(name);
            steps.put(
                    name,
                    new StepView(
                            name,
                            old.status(),
                            old.attempt(),
                            old.output(),
                            old.route(),
                            progress,
                            null,
                            null));
            record(Kind.CHECKPOINTED, this, progress);
        }

        void finish() {
            record(Kind.FINISHED, this, error);
            completion = null;
            if (worker.connected()) {
                deliver();
            } else {
                record(Kind.DEFERRED, this, null);
            }
        }

        void deliver() {
            worker.current = null;
            accept();
            if (duplicateDelay != null) {
                time.schedule(
                        duplicateDelay,
                        WORK,
                        () -> {
                            if (outages == 0) {
                                duplicate();
                            } else {
                                delayedDuplicates.add(this);
                            }
                        });
            }
            wake();
        }

        void duplicate() {
            record(Kind.DUPLICATE, this, null);
            accept();
        }

        void accept() {
            if (!active.remove(this)) {
                record(Kind.STALE, this, null);
                return;
            }
            time.cancel(expiry);
            if (error != null) {
                fail(Kind.FAILED, error);
                return;
            }
            String name = attempt.step();
            StepView old = steps.get(name);
            boolean undo = attempt.compensating();
            StepStatus done = undo ? StepStatus.COMPENSATED : StepStatus.SUCCEEDED;
            checkpoints.remove(name);
            steps.put(
                    name,
                    new StepView(
                            name,
                            done,
                            attempt.round(),
                            undo ? old.output() : result.output(),
                            undo ? old.route() : result.route(),
                            old.checkpoint(),
                            null,
                            null));
            record(Kind.COMMITTED, this, result.output());
            revoke(name);
            plan();
        }

        void fail(Kind kind, String reason) {
            record(kind, this, reason);
            String name = attempt.step();
            if (active.stream().anyMatch(job -> job.attempt.step().equals(name))) {
                return;
            }
            revoke(name);
            StepView old = steps.get(name);
            Step step = workflow.step(name);
            if (attempt.round() < step.maxAttempts()) {
                Duration delay = step.backoff(attempt.round());
                StepStatus next =
                        attempt.compensating() ? StepStatus.COMPENSATION_READY : StepStatus.READY;
                enqueue(old, next, reason, delay);
                record(Kind.RETRY, this, delay.toString());
            } else {
                StepStatus failed =
                        attempt.compensating() ? StepStatus.COMPENSATION_FAILED : StepStatus.FAILED;
                steps.put(
                        name,
                        new StepView(
                                name,
                                failed,
                                old.attempt(),
                                old.output(),
                                old.route(),
                                old.checkpoint(),
                                reason,
                                null));
                plan();
            }
        }

        // Collapse healthy heartbeat ticks. On disconnection only the last renewal strictly before
        // the link event matters. Healing renews immediately, but never at or beyond the deadline.
        void linkChanged() {
            if (expiry != null && !time.instant().isBefore(expiry.time())) {
                expire();
            } else if (worker.current == this && worker.connected()) {
                if (expiry != null) {
                    time.cancel(expiry);
                    expiry = null;
                    renewed = time.instant();
                }
            } else if (expiry == null) {
                Duration interval = lease.dividedBy(3);
                Duration elapsed = Duration.between(renewed, time.instant());
                long ticks = elapsed.isZero() ? 0 : elapsed.minusNanos(1).dividedBy(interval);
                Duration remaining = interval.multipliedBy(ticks).plus(lease).minus(elapsed);
                expiry = time.schedule(remaining, WORK, this::expire);
            }
        }

        void expire() {
            if (outages == 0 && active.remove(this)) {
                fail(Kind.EXPIRED, "Lease expired");
            }
        }
    }

    private final class Worker {
        private final int id;
        private int partitions;
        private int crashes;
        private Execution current;

        Worker(int id) {
            this.id = id;
        }

        boolean connected() {
            return outages == 0 && partitions == 0 && crashes == 0;
        }
    }

    private Simulation fault(Duration after, Duration downtime, Consumer<Boolean> update) {
        if (!downtime.isPositive()) {
            throw new IllegalArgumentException("Fault duration must be positive");
        }
        Duration end = nonnegative(after).plus(downtime);
        time.schedule(after, LINK, () -> changeLink(update, true));
        time.schedule(end, LINK, () -> changeLink(update, false));
        return this;
    }

    private void changeLink(Consumer<Boolean> update, boolean down) {
        update.accept(down);
        // Adjacent fault intervals must not briefly reconnect a worker at their shared boundary.
        if (!linkUpdatePending) {
            linkUpdatePending = true;
            time.schedule(Duration.ZERO, RECONCILE, this::linksChanged);
        }
    }

    private void linksChanged() {
        linkUpdatePending = false;
        // Expiration can revoke other leases or advance the saga before a buffered reply arrives.
        for (Execution job : List.copyOf(active)) {
            if (active.contains(job)) {
                job.linkChanged();
            }
        }
        if (outages == 0) {
            for (Worker worker : workers) {
                if (worker.connected()
                        && worker.current != null
                        && worker.current.completion == null) {
                    time.schedule(Duration.ZERO, WORK, worker.current::deliver);
                }
            }
            delayedDuplicates.forEach(Execution::duplicate);
            delayedDuplicates.clear();
            wake();
        }
    }

    private static final class UnsupportedEffect extends UnsupportedOperationException {
        private static final long serialVersionUID = 1L;

        UnsupportedEffect() {
            super("Simulation does not execute SQL effects; run the workflow with PostgreSQL");
        }
    }
}
