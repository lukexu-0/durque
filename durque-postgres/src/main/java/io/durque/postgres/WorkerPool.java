package io.durque.postgres;

import io.durque.DurqueException;
import io.durque.EffectException;
import io.durque.LostLeaseException;
import io.durque.StepResult;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.WorkerObserver;
import io.durque.scheduling.AdaptiveConcurrency;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A single admission loop owns all claims. Only admitted work gets a lease or an execution thread.
 */
final class WorkerPool implements Worker {
    private static final Logger LOG = LoggerFactory.getLogger(WorkerPool.class);
    private static final String SUCCEEDED = "succeeded";
    private static final String LOST = "lost";
    private static final long INITIAL_YIELD_NANOS = 1_000_000;
    private static final long MAX_YIELD_NANOS = 50_000_000;

    private final Durque engine;
    private final WorkerConfig config;
    private final WorkerObserver observer;
    private final AdaptiveConcurrency concurrency;
    private final AtomicInteger active = new AtomicInteger();
    private final Semaphore changed = new Semaphore(0);
    private final Runnable wakeup = changed::release;
    private final WorkerTimers timers;
    private final Duration renewalInterval;
    private final ScopedValue<Boolean> insideWorker = ScopedValue.newInstance();
    private final ScopedValue.Carrier callbackScope = ScopedValue.where(insideWorker, true);
    private final CompletableFuture<Void> drained;
    private volatile boolean closing;

    WorkerPool(Durque engine, WorkerConfig config, WorkerObserver observer) {
        this.engine = Objects.requireNonNull(engine);
        this.config = Objects.requireNonNull(config);
        this.observer = Objects.requireNonNull(observer);
        concurrency =
                new AdaptiveConcurrency(
                        config.minConcurrency(), config.maxConcurrency(), config.targetLatency());
        renewalInterval = config.lease().dividedBy(3);
        timers = new WorkerTimers(config.id());
        drained =
                CompletableFuture.runAsync(
                        this::dispatch,
                        Thread.ofVirtual().name("durque-poll-" + config.id())::start);
    }

    @Override
    public int active() {
        return active.get();
    }

    @Override
    public int limit() {
        return concurrency.limit();
    }

    @Override
    public void healthy(boolean healthy) {
        concurrency.healthy(healthy);
        changed.release();
        reportConcurrency();
    }

    @Override
    public boolean isTerminated() {
        return drained.isDone();
    }

    @Override
    public void close() {
        closing = true;
        changed.release();
        // An action or observer can initiate shutdown but cannot wait for its own return.
        if (!insideWorker.isBound()) {
            drained.join();
        }
    }

    private void dispatch() {
        var factory = Thread.ofVirtual().name("durque-action-" + config.id() + "-", 0).factory();
        // Close in reverse order: an admitted action keeps its heartbeats while shutdown drains it.
        try (timers;
                var actions = Executors.newThreadPerTaskExecutor(factory)) {
            reportConcurrency();
            long retryMillis = 50;
            long yieldNanos = INITIAL_YIELD_NANOS;
            while (true) {
                changed.drainPermits();
                if (closing) {
                    return;
                }
                if (active() >= limit()) {
                    changed.acquire();
                    continue;
                }
                try {
                    var batch = admit();
                    if (!batch.isEmpty()) {
                        yieldNanos = INITIAL_YIELD_NANOS;
                        active.addAndGet(batch.size());
                        for (var delivery : batch) {
                            actions.execute(new Attempt(delivery));
                        }
                        reportConcurrency();
                    } else {
                        // Register before probing so a submission racing the empty claim wakes us.
                        engine.idleWorkers.add(changed);
                        try {
                            yieldNanos = idle(yieldNanos);
                        } finally {
                            engine.idleWorkers.remove(changed);
                        }
                    }
                    retryMillis = 50;
                } catch (DurqueException unavailable) {
                    if (retryMillis == 50) {
                        LOG.warn(
                                "Worker {} lost contact with the store; retrying",
                                config.id(),
                                unavailable);
                    }
                    observe(() -> observer.unavailable(unavailable));
                    changed.tryAcquire(retryMillis, TimeUnit.MILLISECONDS);
                    retryMillis = Math.min(retryMillis * 2, 5000);
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private List<Dispatch.Delivery> admit() throws InterruptedException {
        // Coalesce competing local scans before checkout. A stalled selector must not
        // prevent another pool from progressing independently on a healthy connection.
        boolean selected = engine.selector.tryAcquire(5, TimeUnit.MILLISECONDS);
        try {
            // Actions may have drained or health may have dropped during the wait.
            int running = active();
            int capacity = limit() - running;
            if (closing || capacity <= 0) {
                return List.of();
            }
            // A starting observer can block or interact with the engine; recheck inputs
            // and authority after the callback rather than preloading them.
            return engine.deliveries(
                    config.id(), config.lease(), capacity, observer == WorkerObserver.NONE);
        } finally {
            if (selected) {
                engine.selector.release();
            }
        }
    }

    private long idle(long yieldNanos) throws InterruptedException {
        // A poll timeout needs only one deadline probe. Local completions wake the hot path
        // directly; no connection is held while sleeping or waiting for an earlier deadline.
        long poll = TimeUnit.NANOSECONDS.convert(config.pollInterval());
        if (poll <= INITIAL_YIELD_NANOS) {
            // The polling interval is already as short as a contested-turn retry.
            // A deadline probe followed by another wait can only delay that retry.
            changed.tryAcquire(poll, TimeUnit.NANOSECONDS);
            return INITIAL_YIELD_NANOS;
        }
        while (!closing && !changed.tryAcquire()) {
            Instant requested = WorkerTimers.now();
            var next = engine.nextDelay();
            if (next.isPresent() && next.get().isZero()) {
                // Retry a crossed deadline promptly, but back off if the turn stays locked.
                if (!changed.tryAcquire(Math.min(poll, yieldNanos), TimeUnit.NANOSECONDS)) {
                    return Math.min(yieldNanos * 2, MAX_YIELD_NANOS);
                }
                break;
            }
            yieldNanos = INITIAL_YIELD_NANOS;
            if (next.isEmpty() || next.get().compareTo(config.pollInterval()) >= 0) {
                if (changed.tryAcquire(poll, TimeUnit.NANOSECONDS)) {
                    break;
                }
            } else {
                timers.schedule(wakeup, requested.plus(next.get()));
                try {
                    changed.tryAcquire(poll, TimeUnit.NANOSECONDS);
                } finally {
                    timers.cancel(wakeup);
                }
                break;
            }
        }
        return INITIAL_YIELD_NANOS;
    }

    private synchronized void reportConcurrency() {
        observe(() -> observer.concurrency(limit(), active()));
    }

    private void observe(Runnable callback) {
        if (observer == WorkerObserver.NONE) {
            return;
        }
        try {
            callbackScope.run(callback);
        } catch (RuntimeException failure) {
            LOG.warn("Worker {} observer failed", config.id(), failure);
        }
    }

    private final class Attempt implements Runnable {
        private final Lease lease;
        private final Runnable heartbeat = this::renew;
        private final Runnable watchdog = this::expireIfDue;
        private final Dispatch.Delivery delivery;
        private Instant giveUpAt;
        private Thread invoking;
        private Thread renewing;
        private boolean done;
        private volatile boolean lost;

        Attempt(Dispatch.Delivery delivery) {
            this.delivery = delivery;
            this.lease = delivery.lease();
        }

        @Override
        public void run() {
            try (var _ = TraceParent.open(delivery.traceParent())) {
                callbackScope.run(this::execute);
            }
        }

        private void execute() {
            long start = System.nanoTime();
            String outcome = LOST;
            try {
                outcome = process();
            } catch (LostLeaseException stale) {
                // Revoked while loading the action or saving a checkpoint.
            } catch (DurqueException unavailable) {
                // A failed acknowledgement is not a failed action. Only the store knows if it
                // committed.
                observe(() -> observer.unavailable(unavailable));
            } finally {
                Thread pending;
                synchronized (this) {
                    done = true;
                    timers.cancel(watchdog);
                    timers.cancel(heartbeat);
                    pending = renewing;
                }
                if (pending != null && !lost) {
                    pending.interrupt();
                }
                Duration elapsed = Duration.ofNanos(System.nanoTime() - start);
                concurrency.record(elapsed, SUCCEEDED.equals(outcome));
                String result = outcome;
                observe(() ->
                        observer.attempt(
                                lease.workflow(),
                                lease.step(),
                                lease.speculative(),
                                lease.compensating(),
                                elapsed,
                                result));
                // Retain this admission until its last renewal exits. Even a driver that
                // ignores interruption cannot accumulate work across attempts.
                WorkerTimers.await(pending);
                active.decrementAndGet();
                changed.release();
                reportConcurrency();
            }
        }

        private String process() {
            StepResult result;
            try {
                result = invoke();
            } catch (EffectException rejected) {
                return fail(rejected);
            } catch (LostLeaseException | DurqueException storeFailure) {
                throw storeFailure;
            } catch (Exception actionFailure) {
                return fail(actionFailure);
            }
            if (lost) {
                return LOST;
            }
            try {
                return engine.complete(lease, result) ? SUCCEEDED : LOST;
            } catch (EffectException rejected) {
                return fail(rejected);
            }
        }

        private StepResult invoke() throws Exception {
            Instant requested = delivery.requested();
            boolean delayed = !WorkerTimers.now().isBefore(requested.plus(renewalInterval));
            synchronized (this) {
                invoking = Thread.currentThread();
                if (delayed) {
                    // The claim reply was late. Bound the synchronous validation itself, but
                    // don't start periodic renewals until PostgreSQL has confirmed ownership.
                    requested = WorkerTimers.now();
                    giveUpAt = requested.plus(config.lease());
                    timers.schedule(watchdog, giveUpAt);
                } else {
                    arm(requested);
                }
            }
            try {
                if (delayed) {
                    if (!engine.heartbeat(lease, config.lease())) {
                        throw new LostLeaseException("Lease expired in transit");
                    }
                    synchronized (this) {
                        requireAuthority();
                        timers.schedule(heartbeat, requested.plus(renewalInterval));
                    }
                }
                observe(() ->
                        observer.starting(
                                lease.workflow(),
                                lease.step(),
                                lease.speculative(),
                                lease.compensating()));
                requireAuthority();
                var context =
                        delayed || delivery.inputs() == null
                                ? engine.context(lease)
                                : delivery.inputs();
                // A checkout or JDBC read can return normally despite a watchdog interrupt.
                requireAuthority();
                return engine.invoke(lease, context);
            } finally {
                synchronized (this) {
                    // Never interrupt our own completion when a concurrent heartbeat sees it
                    // commit.
                    invoking = null;
                }
            }
        }

        private void requireAuthority() {
            if (expireIfDue()) {
                throw new LostLeaseException("Lease expired before invocation");
            }
        }

        private String fail(Exception failure) {
            return !lost && engine.fail(lease, failure) ? "failed" : LOST;
        }

        // Renew from the request time, not the reply, so slow round trips don't consume the margin.
        // The independent watchdog can still interrupt a handler when the heartbeat itself is
        // stuck.
        private void arm(Instant requested) {
            giveUpAt = requested.plus(config.lease());
            if (!WorkerTimers.now().isBefore(giveUpAt)) {
                fence();
                return;
            }
            timers.schedule(heartbeat, requested.plus(renewalInterval));
            timers.schedule(watchdog, giveUpAt);
        }

        private synchronized boolean expireIfDue() {
            // The clock may already have dequeued an old deadline when a renewal replaces it.
            if (!done && !lost && !WorkerTimers.now().isBefore(giveUpAt)) {
                fence();
            }
            return lost;
        }

        private void renew() {
            synchronized (this) {
                if (done || expireIfDue()) {
                    return;
                }
                renewing = Thread.currentThread();
            }
            Instant requested = WorkerTimers.now();
            Instant retryAt = null;
            boolean valid = false;
            try {
                valid = engine.heartbeat(lease, config.lease());
            } catch (DurqueException unavailable) {
                synchronized (this) {
                    if (done || lost) {
                        return;
                    }
                    retryAt = WorkerTimers.now().plus(renewalInterval.dividedBy(2));
                }
                observe(() -> observer.unavailable(unavailable));
            } finally {
                synchronized (this) {
                    renewing = null;
                    // Re-arm only after all callback work (including the observer) has returned.
                    if (!done && !expireIfDue()) {
                        if (valid) {
                            arm(requested);
                        } else if (retryAt != null) {
                            timers.schedule(heartbeat, retryAt);
                        } else {
                            fence();
                        }
                    }
                }
            }
        }

        private void fence() {
            lost = true;
            if (invoking != null) {
                invoking.interrupt();
            }
            if (renewing != null) {
                renewing.interrupt();
            }
        }
    }
}
