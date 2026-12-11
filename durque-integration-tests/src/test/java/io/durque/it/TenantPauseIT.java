package io.durque.it;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.durque.BucketPolicy;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.StepStatus;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.sql.Timestamp;
import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.postgresql.PGConnection;

@Execution(ExecutionMode.SAME_THREAD)
class TenantPauseIT extends PostgresIT {
    private static final Duration LEASE = Duration.ofMinutes(2);

    @AfterEach
    void resetQueues() {
        jdbc.execute("TRUNCATE durque.tenants, durque.buckets, durque.definitions CASCADE");
    }
}
