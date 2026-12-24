package io.durque.spring;

import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.WorkerObserver;
import io.durque.postgres.Durque;
import org.springframework.context.SmartLifecycle;

/** Start after application singletons are ready and drain before their destruction. */
final class ManagedWorker implements Worker, SmartLifecycle {
    private final Durque engine;
    private final WorkerConfig config;
    private final WorkerObserver observer;
    private volatile Worker running;

    ManagedWorker(Durque engine, WorkerConfig config, WorkerObserver observer) {
        this.engine = engine;
        this.config = config;
        this.observer = observer;
    }

    @Override
    public synchronized void start() {
        if (!isRunning()) {
            running = engine.start(config, observer);
        }
    }

    @Override
    public boolean isRunning() {
        return !isTerminated();
    }

    @Override
    public boolean isTerminated() {
        var current = running;
        return current == null || current.isTerminated();
    }

    @Override
    public void stop() {
        Worker current;
        synchronized (this) {
            current = running;
        }
        // A handler can also request shutdown. Never hold the lifecycle monitor while
        // joining it, and keep the delegate available for an external caller to drain.
        if (current != null) {
            current.close();
        }
    }

    @Override
    public void close() {
        stop();
    }

    @Override
    public int active() {
        Worker current = running;
        return current == null ? 0 : current.active();
    }

    @Override
    public int limit() {
        Worker current = running;
        return current == null || current.isTerminated() ? 0 : current.limit();
    }

    @Override
    public void healthy(boolean healthy) {
        Worker current = running;
        if (current == null || current.isTerminated()) {
            throw new IllegalStateException("The Durque worker is not running");
        }
        current.healthy(healthy);
    }
}
