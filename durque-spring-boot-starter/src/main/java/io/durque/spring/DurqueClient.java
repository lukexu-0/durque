package io.durque.spring;

import io.durque.Submission;
import io.durque.postgres.Durque;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

/** Submits work atomically with the host application's Spring JDBC transaction. */
public final class DurqueClient {
    private final Durque engine;
    private final DataSource dataSource;
    private final ObservationRegistry observations;
    private final TransactionTemplate enlisted;

    public DurqueClient(Durque engine, DataSource dataSource, ObservationRegistry observations) {
        this.engine = engine;
        this.dataSource = dataSource;
        this.observations = observations;
        var manager = new DataSourceTransactionManager(dataSource);
        // Leave the rollback decision to the host if it catches a submission failure.
        manager.setGlobalRollbackOnParticipationFailure(false);
        enlisted = new TransactionTemplate(manager);
        enlisted.setPropagationBehavior(TransactionDefinition.PROPAGATION_MANDATORY);
    }

    /** Uses a standalone transaction only if the caller has no active transaction. */
    public UUID submit(Submission submission) {
        return Observation.createNotStarted("durque.submit", observations)
                .observe(() -> submitInContext(submission));
    }

    private UUID submitInContext(Submission submission) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            return engine.submit(submission);
        }
        // Synchronization can bind a connection for cleanup without enlisting it for commit.
        try {
            return enlisted.execute(status -> submitEnlisted(submission));
        } catch (IllegalTransactionStateException e) {
            throw new IllegalStateException(
                    "The active transaction does not manage Durque's DataSource", e);
        }
    }

    private UUID submitEnlisted(Submission submission) {
        var connection = DataSourceUtils.getConnection(dataSource);
        try {
            return engine.submit(connection, submission);
        } finally {
            DataSourceUtils.releaseConnection(connection, dataSource);
        }
    }
}
