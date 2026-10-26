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
        if (running == null) {
            running = engine.start(config, observer);
        }
    }

    @Override
    public boolean isRunning() {
        return running != null;
    }

    @Override
    public synchronized void stop() {
        if (running != null) {
            running.close();
            running = null;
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
        return current == null ? 0 : current.limit();
    }

    @Override
    public void healthy(boolean healthy) {
        Worker current = running;
        if (current == null) {
            throw new IllegalStateException("The Durque worker is not running");
        }
        current.healthy(healthy);
    }
}
