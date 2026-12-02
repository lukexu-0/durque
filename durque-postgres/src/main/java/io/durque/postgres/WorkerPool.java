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
                    var delivery = engine.delivery(config.id(), config.lease());
                    if (delivery.isPresent()) {
                        active.incrementAndGet();
                        actions.execute(new Attempt(delivery.get()));
                        reportConcurrency();
                    } else {
                        // Register before probing so a submission racing the empty claim wakes us.
                        engine.idleWorkers.add(changed);
                        try {
                            idle();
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

    private void idle() throws InterruptedException {
        // A poll timeout needs only one deadline probe. Local completions wake the hot path
        // directly; no connection is held while sleeping or waiting for an earlier deadline.
        long poll = TimeUnit.NANOSECONDS.convert(config.pollInterval());
        while (!closing && !changed.tryAcquire()) {
            Instant requested = WorkerTimers.now();
            var next = engine.nextDelay();
            if (next.isEmpty() || next.get().compareTo(config.pollInterval()) >= 0) {
                if (changed.tryAcquire(poll, TimeUnit.NANOSECONDS)) {
                    return;
                }
            } else if (next.get().isZero()) {
                // Contended scheduler turn or crossed deadline. Yield briefly, then retry.
                changed.tryAcquire(Math.min(poll, 1_000_000), TimeUnit.NANOSECONDS);
                return;
            } else {
                timers.schedule(wakeup, requested.plus(next.get()));
                try {
                    changed.tryAcquire(poll, TimeUnit.NANOSECONDS);
                } finally {
                    timers.cancel(wakeup);
                }
                return;
            }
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
        private final Dispatch.Delivery delivery;
        private Instant giveUpAt;
        private Thread invoking;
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
            var requested = delivery.requested();
            if (!WorkerTimers.now().isBefore(requested.plus(renewalInterval))) {
                // A delayed response can still contain a valid lease. Ask its authority before
                // starting work rather than spending an attempt without invoking the handler.
                requested = WorkerTimers.now();
                if (!engine.heartbeat(lease, config.lease())) {
                    throw new LostLeaseException("Lease expired in transit");
                }
            }
            synchronized (this) {
                invoking = Thread.currentThread();
                arm(requested);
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
