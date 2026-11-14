package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.durque.LostLeaseException;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import java.sql.Statement;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

@Execution(ExecutionMode.SAME_THREAD)
class PostLockIT extends PostgresIT {
    private enum Write {
        COMPLETE,
        CHECKPOINT,
        FAIL
    }

    private static void awaitCondition(Statement sql, String query) {
        await().pollInSameThread()
                .pollInterval(Duration.ofMillis(10))
                .atMost(5, SECONDS)
                .until(() -> {
                    try (var row = sql.executeQuery(query)) {
                        return row.next() && row.getBoolean(1);
                    }
                });
    }
}
