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
}
