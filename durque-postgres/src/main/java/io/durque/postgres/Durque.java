package io.durque.postgres;

import io.durque.BucketPolicy;
import io.durque.HistoryEntry;
import io.durque.RunView;
import io.durque.SqlEffect;
import io.durque.StepContext;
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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;

/** Thread-safe embedded engine. The caller owns its DataSource and every started Worker. */
public final class Durque {
    private final DataSource source;
    private final Catalog catalog;
    final Set<Semaphore> idleWorkers = ConcurrentHashMap.newKeySet();
    // Embedded pools on this engine visit the same rotation. Let a concurrent query
    // finish before starting an identical scan, but never wait on a stalled database.
    final Semaphore selector = new Semaphore(1, true);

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
        return published(Db.read(source, c -> Submissions.standalone(c, catalog, request)));
    }

    /** Join a caller-owned application transaction. This method never commits or closes it. */
    public UUID submit(Connection transaction, Submission request) {
        try {
            if (transaction.getAutoCommit()) {
                throw new IllegalArgumentException(
                        "Submission requires an open application transaction");
            }
            return Submissions.enlisted(transaction, catalog, request);
        } catch (SQLException e) {
            throw Db.failure(e);
        }
    }

    /** Restrict reads and forks to a single tenant selected by a trusted caller. */
    public TenantRuns tenant(String tenant) {
        return new TenantRuns(source, catalog, tenant, this::signal);
    }

    public Optional<RunView> find(UUID id) {
        return Db.read(source, c -> Runs.find(c, id));
    }

    public RunView at(UUID id, long revision) {
        return Db.read(source, c -> Runs.at(c, id, revision, null));
    }

    public List<HistoryEntry> history(UUID id) {
        return Db.read(source, c -> Runs.history(c, id));
    }

    /**
     * Branch saved state, not application data. New work gets a new run identity and fresh fences.
     */
    public UUID fork(UUID id, long revision, String newKey) {
        return published(
                Db.tx(source, c -> Submissions.fork(c, catalog, id, revision, newKey, null)));
    }

    private UUID published(UUID id) {
        // An in-process hint only after our own COMMIT. Polling remains authoritative for
        // caller-owned transactions, other JVMs and missed signals.
        signal();
        return id;
    }

    /** Wake idle local workers after a caller-managed commit. Never grants execution authority. */
    public void signal() {
        idleWorkers.forEach(Semaphore::release);
    }

    /** Stop or resume new admissions without invalidating leases already held by this tenant. */
    public void pauseTenant(String tenant, boolean paused) {
        Text.identifier(tenant, "tenant");
        Db.write(source, c -> Dispatch.pause(c, tenant, paused));
        if (!paused) {
            signal();
        }
    }

    /** Database-wide queue state. No run identifiers or user payloads are exposed. */
    public QueueSnapshot queueSnapshot() {
        return Db.read(source, QueueSnapshot::read);
    }

    public void configureTenant(String name, TenantPolicy policy) {
        Text.identifier(name, "tenant");
        Db.write(source, c -> Dispatch.tenant(c, name, policy));
        signal();
    }

    public void configureBucket(String name, BucketPolicy policy) {
        Text.identifier(name, "bucket");
        Db.write(source, c -> Dispatch.bucket(c, name, policy));
        signal();
    }

    public Worker start(WorkerConfig config) {
        return start(config, WorkerObserver.NONE);
    }

    public Worker start(WorkerConfig config, WorkerObserver observer) {
        return new WorkerPool(this, config, observer);
    }

    /**
     * Low-level worker API. Reap one abandoned attempt before dispatch, including in an idle queue.
     */
    public Optional<Lease> claim(String worker, Duration lease) {
        Text.identifier(worker, "worker id");
        requireLease(lease);
        var batch = deliveries(worker, lease, 1, false);
        return batch.isEmpty() ? Optional.empty() : Optional.of(batch.getFirst().lease());
    }

    List<Dispatch.Delivery> deliveries(
            String worker, Duration lease, int capacity, boolean preload) {
        return Db.read(
                source,
                connection -> {
                    if (connection.getAutoCommit()) {
                        var window =
                                Dispatch.window(
                                        connection,
                                        catalog,
                                        worker,
                                        lease,
                                        capacity,
                                        preload ? this : null);
                        if (window != null) {
                            return window;
                        }
                    }
                    return Db.tx(
                            connection,
                            c -> {
                                // Never hold a recovered run lock while entering a new tenant's
                                // rotation.
                                if (Attempts.reconcile(c, catalog, 1) != 0) {
                                    c.commit();
                                }
                                return Dispatch.claim(c, catalog, worker, lease, capacity);
                            });
                });
    }

    public boolean heartbeat(Lease lease, Duration extension) {
        requireLease(extension);
        var workflow = catalog.find(lease.workflow(), lease.version());
        return workflow != null
                && Db.tx(
                        source,
                        c -> Dispatch.heartbeat(c, lease, workflow.fingerprint(), extension));
    }

    /** Execute action code without holding a connection, run lock, or database transaction. */
    public StepResult invoke(Lease lease) throws Exception {
        return invoke(lease, context(lease));
    }

    StepContext context(Lease lease) {
        var workflow = catalog.require(lease.workflow(), lease.version());
        return Db.read(
                source,
                c ->
                        Attempts.context(
                                c,
                                workflow,
                                lease,
                                (progress, effect) -> checkpoint(lease, progress, effect)));
    }

    // The worker checks its local watchdog between loading inputs and running the action.
    StepResult invoke(Lease lease, StepContext context) throws Exception {
        var workflow = catalog.require(lease.workflow(), lease.version());
        var step = workflow.step(lease.step());
        var action = lease.compensating() ? step.compensation() : step.action();
        return Objects.requireNonNull(action.run(context), "Action returned null");
    }

    /** Commit a progress token and its effect together; duplicate tokens never reapply a write. */
    public void checkpoint(Lease lease, String progress, SqlEffect effect) {
        Text.validate(progress, "progress");
        var definition = catalog.requireDefinition(lease.workflow(), lease.version());
        Db.read(
                source,
                c -> {
                    Attempts.checkpoint(c, definition, lease, progress, effect);
                    return null;
                });
    }

    /** False means the attempt lost authority; in that case the result's effect was not invoked. */
    public boolean complete(Lease lease, StepResult result) {
        var definition = catalog.requireDefinition(lease.workflow(), lease.version());
        return Db.read(source, c -> Attempts.complete(c, definition, lease, result));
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
        return Db.read(source, c -> Wakeups.next(c, catalog).map(Wakeups.Deadline::at));
    }

    Optional<Duration> nextDelay() {
        return Db.read(source, c -> Wakeups.next(c, catalog).map(Wakeups.Deadline::delay));
    }

    private static void requireLease(Duration duration) {
        if (duration.compareTo(Duration.ofMillis(1)) < 0) {
            throw new IllegalArgumentException("lease must be at least one millisecond");
        }
    }
}
