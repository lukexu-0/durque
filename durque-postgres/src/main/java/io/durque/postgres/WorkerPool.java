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

    static Worker start(Durque engine, WorkerConfig config, WorkerObserver observer) {
        return new WorkerPool(engine, config, observer);
    }

    private WorkerPool(Durque engine, WorkerConfig config, WorkerObserver observer) {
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
                    Instant requested = WorkerTimers.now();
                    var lease = engine.claim(config.id(), config.lease());
                    if (lease.isPresent()) {
                        active.incrementAndGet();
                        actions.execute(new Attempt(lease.get(), requested));
                        reportConcurrency();
                    } else {
                        idle();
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

    private void idle() throws InterruptedException {
        if (closing || changed.availablePermits() != 0) {
            return;
        }
        // Compare a DB-relative interval with a monotonic clock. An overdue result may indicate
        // a contended row or a deadline crossed between the empty claim and this lookup.
        Instant requested = WorkerTimers.now();
        var remaining = engine.nextDelay();
        if (remaining.isPresent() && remaining.get().compareTo(config.pollInterval()) < 0) {
            var delay = remaining.get();
            if (delay.isZero()) {
                delay = Duration.ofMillis(10);
            }
            timers.schedule(wakeup, requested.plus(delay));
        }
        try {
            changed.tryAcquire(
                    TimeUnit.NANOSECONDS.convert(config.pollInterval()), TimeUnit.NANOSECONDS);
        } finally {
            timers.cancel(wakeup);
        }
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
        private final Runnable watchdog = this::expire;
        private final Instant claimed;
        private Instant giveUpAt;
        private Thread invoking;
        private boolean done;
        private volatile boolean lost;

        Attempt(Lease lease, Instant requested) {
            this.lease = lease;
            claimed = requested;
        }

        @Override
        public void run() {
            try (var _ = TraceParent.open(lease.traceParent())) {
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
                synchronized (this) {
                    done = true;
                    timers.cancel(watchdog);
                    timers.cancel(heartbeat);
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
            synchronized (this) {
                invoking = Thread.currentThread();
                arm(claimed);
            }
            try {
                observe(() ->
                        observer.starting(
                                lease.workflow(),
                                lease.step(),
                                lease.speculative(),
                                lease.compensating()));
                if (lost) {
                    throw new LostLeaseException("Lease expired before invocation");
                }
                return engine.invoke(lease);
            } finally {
                synchronized (this) {
                    // Never interrupt our own completion when a concurrent heartbeat sees it
                    // commit.
                    invoking = null;
                }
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

        private synchronized void expire() {
            // The clock may already have dequeued an old deadline when a renewal replaces it.
            if (!done && !lost && !WorkerTimers.now().isBefore(giveUpAt)) {
                fence();
            }
        }

        private void renew() {
            synchronized (this) {
                if (done || lost) {
                    return;
                }
            }
            Instant requested = WorkerTimers.now();
            try {
                boolean valid = engine.heartbeat(lease, config.lease());
                synchronized (this) {
                    if (done || lost) {
                        return;
                    }
                    if (valid) {
                        arm(requested);
                    } else {
                        fence();
                    }
                }
            } catch (DurqueException unavailable) {
                synchronized (this) {
                    if (done || lost) {
                        return;
                    }
                    timers.schedule(
                            heartbeat, WorkerTimers.now().plus(renewalInterval.dividedBy(2)));
                }
                observe(() -> observer.unavailable(unavailable));
            }
        }

        private void fence() {
            lost = true;
            if (invoking != null) {
                invoking.interrupt();
            }
        }
    }
}
