package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Worker;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.assertj.AssertableApplicationContext;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Configuration;

class ManagedDrainIT extends PostgresIT {
    private static final Duration TIMEOUT = Duration.ofSeconds(5);

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class HostApplication {}

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void managedStopDrainsAHandlerAndCanRestart(boolean externalStopFirst) throws Exception {
        var workflowName = "managed-drain-" + externalStopFirst;
        var managedWorker = new AtomicReference<Worker>();
        var calls = new AtomicInteger();
        var entered = new CountDownLatch(1);
        var closeFromHandler = new CountDownLatch(1);
        var handlerCloseReturned = new CountDownLatch(1);
        var finishHandler = new CountDownLatch(1);
        Step.Builder step =
                Step.named(
                        "drain",
                        (StepContext ignored) -> {
                            if (calls.getAndIncrement() == 0) {
                                entered.countDown();
                                expect(closeFromHandler);
                                managedWorker.get().close();
                                handlerCloseReturned.countDown();
                                expect(finishHandler);
                            }
                            return StepResult.complete("done");
                        });

        host(workflowName, step)
                .run(context -> {
                    var worker = context.getBean(Worker.class);
                    var lifecycle = (SmartLifecycle) worker;
                    managedWorker.set(worker);
                    var engine = context.getBean(Durque.class);
                    engine.submit(
                            new Submission(workflowName, workflowName, 1, "first", "payload"));
                    expect(entered);

                    Shutdown shutdown = null;
                    try {
                        if (externalStopFirst) {
                            shutdown = stop(context);
                            awaitDraining(shutdown);
                            closeFromHandler.countDown();
                        } else {
                            closeFromHandler.countDown();
                            expect(handlerCloseReturned);
                            assertThat(worker.isTerminated()).isFalse();
                            shutdown = stop(context);
                            awaitDraining(shutdown);
                        }

                        expect(handlerCloseReturned);
                        assertThat(worker.isTerminated()).isFalse();
                        assertThat(shutdown.completion().isDone()).isFalse();
                        finishHandler.countDown();
                        shutdown.completion().get(TIMEOUT.toSeconds(), SECONDS);

                        assertThat(context.isRunning()).isFalse();
                        assertThat(lifecycle.isRunning()).isFalse();
                        assertThat(worker.isTerminated()).isTrue();

                        context.start();
                        assertThat(context.getBean(Worker.class)).isSameAs(worker);
                        assertThat(lifecycle.isRunning()).isTrue();
                        assertThat(worker.isTerminated()).isFalse();

                        var restarted =
                                engine.submit(
                                        new Submission(
                                                workflowName,
                                                workflowName,
                                                1,
                                                "after-restart",
                                                "payload"));
                        await().atMost(TIMEOUT)
                                .until(() ->
                                        engine.find(restarted)
                                                .map(run -> run.status() == RunStatus.SUCCEEDED)
                                                .orElse(false));
                    } finally {
                        closeFromHandler.countDown();
                        finishHandler.countDown();
                        if (shutdown != null) {
                            shutdown.completion().get(TIMEOUT.toSeconds(), SECONDS);
                        }
                    }
                });
    }

    private ApplicationContextRunner host(String name, Step.Builder step) {
        return new ApplicationContextRunner()
                .withUserConfiguration(HostApplication.class)
                .withPropertyValues(
                        "spring.datasource.url=" + jdbcUrl,
                        "spring.datasource.username=" + username,
                        "spring.datasource.password=" + password,
                        "spring.datasource.hikari.minimum-idle=1",
                        "durque.worker.id=managed-drain",
                        "durque.worker.poll-interval=10ms",
                        "durque.worker.lease=5s")
                .withBean(Workflow.class, () -> Workflow.builder(name, 1).step(step).build());
    }

    private static Shutdown stop(AssertableApplicationContext context) {
        var started = new CountDownLatch(1);
        var completion = new CompletableFuture<Void>();
        var thread =
                Thread.ofVirtual()
                        .start(() -> {
                            started.countDown();
                            try {
                                context.stop();
                                completion.complete(null);
                            } catch (Throwable failure) {
                                completion.completeExceptionally(failure);
                            }
                        });
        return new Shutdown(thread, started, completion);
    }

    private static void awaitDraining(Shutdown shutdown) throws InterruptedException {
        expect(shutdown.started());
        await().atMost(TIMEOUT)
                .until(() ->
                        shutdown.completion().isDone()
                                || shutdown.thread().getState() == Thread.State.WAITING);
        assertThat(shutdown.completion().isDone()).isFalse();
    }

    private static void expect(CountDownLatch latch) throws InterruptedException {
        assertThat(latch.await(TIMEOUT.toSeconds(), SECONDS)).isTrue();
    }

    private record Shutdown(
            Thread thread, CountDownLatch started, CompletableFuture<Void> completion) {}
}
