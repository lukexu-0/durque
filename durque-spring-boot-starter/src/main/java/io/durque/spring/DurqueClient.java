package io.durque.spring;

import io.durque.Submission;
import io.durque.postgres.Durque;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.DataSourceUtils;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/** Submits work atomically with the host application's Spring JDBC transaction. */
public final class DurqueClient {
    private final Durque engine;
    private final DataSource dataSource;
    private final ObservationRegistry observations;

    public DurqueClient(Durque engine, DataSource dataSource, ObservationRegistry observations) {
        this.engine = engine;
        this.dataSource = dataSource;
        this.observations = observations;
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
        // Check before getConnection: synchronization alone can bind an unenlisted connection.
        if (!TransactionSynchronizationManager.hasResource(dataSource)) {
            throw new IllegalStateException(
                    "The active transaction does not manage Durque's DataSource");
        }
        var connection = DataSourceUtils.getConnection(dataSource);
        try {
            return engine.submit(connection, submission);
        } finally {
            DataSourceUtils.releaseConnection(connection, dataSource);
        }
    }
}
