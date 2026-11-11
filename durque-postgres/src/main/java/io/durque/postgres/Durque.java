package io.durque.postgres;

import io.durque.BucketPolicy;
import io.durque.HistoryEntry;
import io.durque.RunView;
import io.durque.SqlEffect;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Worker;
import io.durque.WorkerConfig;
import io.durque.WorkerObserver;
import io.durque.Workflow;
import io.durque.internal.Text;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;

/** Thread-safe embedded engine. The caller owns its DataSource and every started Worker. */
public final class Durque {
    private final DataSource source;
    private final Catalog catalog;

    public Durque(DataSource dataSource, Collection<Workflow> workflows) {
        source = Objects.requireNonNull(dataSource);
        catalog = new Catalog(workflows);
        migrate(source);
    }

    public static void migrate(DataSource dataSource) {
        Flyway.configure()
                .dataSource(dataSource)
                .schemas("durque")
                .defaultSchema("durque")
                .locations("classpath:durque/migration")
                .load()
                .migrate();
    }

    /** Idempotent within a tenant. A conflicting use of the same key is rejected. */
    public UUID submit(Submission request) {
        return Db.tx(source, c -> Submissions.create(c, catalog, request, null));
    }

    /** Join a caller-owned application transaction. This method never commits or closes it. */
    public UUID submit(Connection transaction, Submission request) {
        try {
            if (transaction.getAutoCommit()) {
                throw new IllegalArgumentException(
                        "Submission requires an open application transaction");
            }
            return Submissions.create(transaction, catalog, request, null);
        } catch (SQLException e) {
            throw Db.failure(e);
        }
    }

    public Optional<RunView> find(UUID id) {
        return Db.tx(source, c -> Runs.find(c, id));
    }

    public RunView at(UUID id, long revision) {
        return Db.tx(source, c -> Runs.at(c, id, revision));
    }

    public List<HistoryEntry> history(UUID id) {
        return Db.tx(source, c -> Runs.history(c, id));
    }

    /**
     * Branch saved state, not application data. New work gets a new run identity and fresh fences.
     */
    public UUID fork(UUID id, long revision, String newKey) {
        return Db.tx(source, c -> Submissions.fork(c, catalog, id, revision, newKey));
    }

    public void configureTenant(String name, TenantPolicy policy) {
        Text.identifier(name, "tenant");
        Db.tx(
                source,
                c -> {
                    Dispatch.tenant(c, name, policy);
                    return null;
                });
    }

    public void configureBucket(String name, BucketPolicy policy) {
        Text.identifier(name, "bucket");
        Db.tx(
                source,
                c -> {
                    Dispatch.bucket(c, name, policy);
                    return null;
                });
    }

    public Worker start(WorkerConfig config) {
        return start(config, WorkerObserver.NONE);
    }

    public Worker start(WorkerConfig config, WorkerObserver observer) {
        return WorkerPool.start(this, config, observer);
    }

    /**
     * Low-level worker API. Reap one abandoned attempt before dispatch, including in an idle queue.
     */
    public Optional<Lease> claim(String worker, Duration lease) {
        Text.identifier(worker, "worker id");
        requireLease(lease);
        return Db.tx(
                source,
                c -> {
                    Attempts.reconcile(c, catalog, 1);
                    return Dispatch.claim(c, catalog, worker, lease);
                });
    }

    public boolean heartbeat(Lease lease, Duration extension) {
        requireLease(extension);
        return Db.tx(source, c -> Dispatch.heartbeat(c, lease, extension));
    }

    /** Execute action code without holding a connection, run lock, or database transaction. */
    public StepResult invoke(Lease lease) throws Exception {
        var workflow = catalog.require(lease.workflow(), lease.version());
        var context =
                Db.tx(
                        source,
                        c ->
                                Attempts.context(
                                        c,
                                        workflow,
                                        lease,
                                        (progress, effect) -> checkpoint(lease, progress, effect)));
        var step = workflow.step(lease.step());
        var action = lease.compensating() ? step.compensation() : step.action();
        return Objects.requireNonNull(action.run(context), "Action returned null");
    }

    /** Commit a progress token and its effect together; duplicate tokens never reapply a write. */
    public void checkpoint(Lease lease, String progress, SqlEffect effect) {
        Text.validate(progress, "progress");
        var workflow = catalog.require(lease.workflow(), lease.version());
        Db.tx(
                source,
                c -> {
                    Attempts.checkpoint(c, workflow, lease, progress, effect);
                    return null;
                });
    }

    /** False means the attempt lost authority; in that case the result's effect was not invoked. */
    public boolean complete(Lease lease, StepResult result) {
        var workflow = catalog.require(lease.workflow(), lease.version());
        return Db.tx(source, c -> Attempts.complete(c, workflow, lease, result));
    }

    public boolean fail(Lease lease, Throwable failure) {
        var workflow = catalog.require(lease.workflow(), lease.version());
        return Db.tx(source, c -> Attempts.fail(c, workflow, lease, failure));
    }

    /** Reconcile up to limit expired attempts that this worker knows how to execute. */
    public int reconcile(int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be positive");
        }
        return Db.tx(source, c -> Attempts.reconcile(c, catalog, limit));
    }

    public Optional<Instant> nextDeadline() {
        return Db.tx(source, c -> Wakeups.next(c, catalog).map(Wakeups.Deadline::at));
    }

    Optional<Duration> nextDelay() {
        return Db.tx(source, c -> Wakeups.next(c, catalog).map(Wakeups.Deadline::delay));
    }

    private static void requireLease(Duration duration) {
        if (duration.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException("lease must be at least one millisecond");
        }
    }
}
