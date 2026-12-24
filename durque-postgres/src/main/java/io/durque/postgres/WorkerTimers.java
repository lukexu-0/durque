package io.durque.postgres;

import io.durque.scheduling.TimingWheel;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** One wheel per pool; never run JDBC on the clock thread or keep ticking an empty wheel. */
final class WorkerTimers implements AutoCloseable {
    private static final long TICK_MILLIS = 10;
    private final TimingWheel<Runnable> wheel =
            new TimingWheel<>(Duration.ofMillis(TICK_MILLIS), now());
    private final ScheduledExecutorService clock;
    private final ExecutorService callbacks;
    private ScheduledFuture<?> ticking;

    WorkerTimers(String id) {
        clock =
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofVirtual().name("durque-clock-" + id).factory());
        callbacks =
                Executors.newThreadPerTaskExecutor(
                        Thread.ofVirtual().name("durque-timer-" + id + "-", 0).factory());
    }

    // The wheel represents elapsed time. A wall-clock correction must not stall lease renewal.
    static Instant now() {
        return Instant.EPOCH.plusNanos(System.nanoTime());
    }

    synchronized void schedule(Runnable callback, Instant deadline) {
        wheel.schedule(callback, deadline);
        if (ticking == null) {
            ticking =
                    clock.scheduleWithFixedDelay(
                            this::tick, TICK_MILLIS, TICK_MILLIS, TimeUnit.MILLISECONDS);
        }
    }

    void cancel(Runnable callback) {
        wheel.cancel(callback);
    }

    // Each callback has its own virtual thread. Wait outside the attempt lock so its cleanup
    // can finish; a watchdog may already have interrupted the joining action.
    static void await(Thread callback) {
        if (callback == null) {
            return;
        }
        boolean interrupted = false;
        while (callback.isAlive()) {
            try {
                callback.join();
            } catch (InterruptedException interruptedWhileDraining) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private void tick() {
        List<Runnable> due;
        synchronized (this) {
            due = wheel.advance(now());
            if (wheel.size() == 0) {
                ticking.cancel(false);
                ticking = null;
            }
        }
        due.forEach(callbacks::execute);
    }

    @Override
    public void close() {
        clock.close();
        callbacks.close();
    }
}
