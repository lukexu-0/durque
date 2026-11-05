package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.Action;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Submission;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.WorkerObserver;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;

class WorkerIT extends PostgresIT {
    private static WorkerConfig config(String id, int min, int max) {
        return new WorkerConfig(
                id, min, max, Duration.ofSeconds(3), Duration.ofMillis(50), Duration.ofSeconds(30));
    }

    private static final class Signals implements WorkerObserver {
        private final ThreadLocal<String> started = new ThreadLocal<>();
        private final ConcurrentLinkedQueue<String> outcomes = new ConcurrentLinkedQueue<>();
        private final CountDownLatch unavailable = new CountDownLatch(1);
        private volatile int active;

        @Override
        public void starting(String name, String step, boolean speculative, boolean compensation) {
            started.set(name + "." + step);
        }

        @Override
        public void attempt(
                String name,
                String step,
                boolean speculative,
                boolean compensation,
                Duration elapsed,
                String outcome) {
            if (Thread.currentThread().isVirtual() && (name + "." + step).equals(started.get())) {
                outcomes.add(started.get() + ":" + outcome);
            }
        }

        @Override
        public void concurrency(int limit, int active) {
            this.active = active;
        }

        @Override
        public void unavailable(Throwable failure) {
            unavailable.countDown();
        }
    }

    private static final class GatedAction implements Action {
        private final CountDownLatch entered;
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch interrupted = new CountDownLatch(1);

        GatedAction(int participants) {
            entered = new CountDownLatch(participants);
        }

        @Override
        public StepResult run(StepContext context) throws InterruptedException {
            entered.countDown();
            try {
                if (!release.await(15, SECONDS)) {
                    throw new IllegalStateException("action gate timed out");
                }
            } catch (InterruptedException lost) {
                interrupted.countDown();
                throw lost;
            }
            return StepResult.complete(context.step());
        }
    }
}
