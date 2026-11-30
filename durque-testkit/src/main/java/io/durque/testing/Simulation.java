package io.durque.testing;

import static io.durque.testing.Timeline.Phase.DISPATCH;
import static io.durque.testing.Timeline.Phase.LINK;
import static io.durque.testing.Timeline.Phase.RECONCILE;
import static io.durque.testing.Timeline.Phase.WORK;

import io.durque.RunStatus;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepView;
import io.durque.Workflow;
import io.durque.internal.Text;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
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
    private final Map<Step, Timeline.Ticket> timers = new HashMap<>();
    private final ArrayDeque<Step> ready = new ArrayDeque<>();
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
    private SimulatedRun run;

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
        return run == null ? Map.of() : run.snapshot();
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
        run =
                new SimulatedRun(
                        this,
                        runId,
                        Objects.requireNonNull(workflow),
                        Objects.requireNonNull(input));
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
        if (run == null) {
            throw new IllegalStateException("Start a workflow first");
        }
        if (driving) {
            throw new IllegalStateException("Cannot advance time from a callback");
        }
        driving = true;
        try {
            time.advance(until);
            return run.status();
        } finally {
            driving = false;
        }
    }

    private void configuring() {
        if (run != null) {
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

    void record(Kind kind, Attempt attempt, String detail) {
        history.add(new Event(time.instant(), kind, attempt, detail));
    }

    Instant schedule(Step step, Duration delay) {
        var ticket =
                time.schedule(
                        delay,
                        WORK,
                        () -> {
                            timers.remove(step);
                            ready.addLast(step);
                            wake();
                        });
        timers.put(step, ticket);
        return ticket.time();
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

    private void claim(Worker worker, Step step) {
        Attempt attempt = run.claim(step, ++fence, worker.id);
        Execution job = new Execution(worker, step, attempt);
        if (!attempt.speculative() && job.hedged) {
            schedule(step, step.speculateAfter());
        }
        active.add(job);
        worker.current = job;
        record(Kind.STARTED, attempt, null);
        Duration delay = nonnegative(latency.apply(attempt));
        if (failures.test(attempt)) {
            job.error = "Injected failure";
        } else {
            job.invoke();
        }
        job.completion = time.schedule(delay, WORK, job::finish);
    }

    private boolean unschedule(Step step) {
        var timer = timers.remove(step);
        if (timer == null) {
            return ready.remove(step);
        }
        time.cancel(timer);
        return true;
    }

    void revoke(Step step) {
        unschedule(step);
        revokeActive(step);
    }

    private void revokeActive(Step step) {
        for (var it = active.iterator(); it.hasNext(); ) {
            Execution job = it.next();
            if (job.step == step) {
                it.remove();
                time.cancel(job.expiry);
                record(Kind.REVOKED, job.attempt, null);
            }
        }
    }

    private final class Execution {
        private final Worker worker;
        private final Step step;
        private final Attempt attempt;
        private final boolean hedged;
        private Instant renewed = time.instant();
        private Timeline.Ticket expiry;
        private Timeline.Ticket completion;
        private StepResult result;
        private String error;
        private boolean invoking;

        Execution(Worker worker, Step step, Attempt attempt) {
            this.worker = worker;
            this.step = step;
            this.attempt = attempt;
            hedged = !attempt.compensating() && step.speculateAfter() != null;
        }

        void invoke() {
            var action = attempt.compensating() ? step.compensation() : step.action();
            var context = run.context(step, attempt, this::checkpoint);
            invoking = true;
            try {
                result = Objects.requireNonNull(action.run(context), "Action returned null");
            } catch (UnsupportedEffect e) {
                throw e;
            } catch (Exception e) {
                error = e.toString();
            } finally {
                invoking = false;
            }
            if (result != null && result.effect() != SqlEffect.NONE) {
                throw new UnsupportedEffect();
            }
        }

        void checkpoint(String progress, SqlEffect effect) {
            if (!invoking) {
                throw new IllegalStateException("Checkpoint outside action invocation");
            }
            Text.validate(progress, "progress");
            if (hedged) {
                throw new IllegalStateException("Speculation and checkpoints cannot be combined");
            }
            if (effect != SqlEffect.NONE) {
                throw new UnsupportedEffect();
            }
            run.checkpoint(attempt, progress);
        }

        void finish() {
            record(Kind.FINISHED, attempt, error);
            completion = null;
            if (worker.connected()) {
                deliver();
            } else {
                record(Kind.DEFERRED, attempt, null);
            }
        }

        void deliver() {
            worker.current = null;
            accept();
            if (duplicateDelay != null) {
                time.schedule(duplicateDelay, WORK, this::duplicate);
            }
            wake();
        }

        void duplicate() {
            if (outages == 0) {
                record(Kind.DUPLICATE, attempt, null);
                accept();
            } else {
                delayedDuplicates.add(this);
            }
        }

        void accept() {
            if (!active.remove(this)) {
                record(Kind.STALE, attempt, null);
                return;
            }
            time.cancel(expiry);
            if (error != null) {
                fail(Kind.FAILED, error);
                return;
            }
            record(Kind.COMMITTED, attempt, result.output());
            if (hedged && !unschedule(step)) {
                revokeActive(step);
            }
            run.commit(attempt, result);
        }

        void fail(Kind kind, String reason) {
            record(kind, attempt, reason);
            if (hedged && !unschedule(step)) {
                for (Execution job : active) {
                    if (job.step == step) {
                        return;
                    }
                }
            }
            run.fail(step, attempt, reason);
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
