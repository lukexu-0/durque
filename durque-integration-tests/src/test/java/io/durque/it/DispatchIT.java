package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import io.durque.BucketPolicy;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class DispatchIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(2);

    private Instant databaseTime() throws SQLException {
        try (var c = dataSource.getConnection();
                var query = c.createStatement();
                var row = query.executeQuery("SELECT clock_timestamp()")) {
            row.next();
            return row.getTimestamp(1).toInstant();
        }
    }

    private void awaitDatabaseTime(Instant instant) {
        await().pollDelay(Duration.ZERO)
                .pollInterval(Duration.ofMillis(10))
                .atMost(Duration.ofSeconds(5))
                .until(() -> !databaseTime().isBefore(instant));
    }

    private Durque engine(Workflow... workflows) {
        return new Durque(dataSource, List.of(workflows));
    }

    private static Workflow workflow(String name, Step.Builder step) {
        return Workflow.builder(name, 1).step(step).build();
    }

    private static Step.Builder work() {
        return Step.named("work", context -> StepResult.complete(context.input()));
    }

    private static UUID submit(Durque engine, String tenant, Workflow workflow, String key) {
        return engine.submit(new Submission(tenant, workflow.name(), workflow.version(), key, key));
    }
}
