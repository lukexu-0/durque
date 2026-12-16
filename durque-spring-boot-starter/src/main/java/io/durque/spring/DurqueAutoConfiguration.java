package io.durque.spring;

import io.durque.Worker;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import java.util.List;
import javax.sql.DataSource;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.sql.init.dependency.DependsOnDatabaseInitialization;
import org.springframework.context.annotation.Bean;

@AutoConfiguration(after = DataSourceAutoConfiguration.class)
@ConditionalOnSingleCandidate(DataSource.class)
@ConditionalOnBean(Workflow.class)
@EnableConfigurationProperties(WorkerProperties.class)
public final class DurqueAutoConfiguration {
    @Bean
    @ConditionalOnMissingBean
    @DependsOnDatabaseInitialization
    Durque durque(DataSource dataSource, List<Workflow> workflows) {
        return new Durque(dataSource, workflows);
    }

    @Bean
    @ConditionalOnMissingBean
    DurqueClient durqueClient(
            Durque engine,
            DataSource dataSource,
            ObjectProvider<ObservationRegistry> observations) {
        return new DurqueClient(
                engine, dataSource, observations.getIfAvailable(() -> ObservationRegistry.NOOP));
    }

    @Bean
    QueueTelemetry durqueQueueTelemetry(Durque engine, ObjectProvider<MeterRegistry> registries) {
        return new QueueTelemetry(engine, registries.getIfAvailable());
    }

    @Bean
    @ConditionalOnMissingBean(Worker.class)
    @ConditionalOnBooleanProperty(name = "durque.worker.enabled", matchIfMissing = true)
    ManagedWorker durqueWorker(
            Durque engine,
            WorkerProperties properties,
            ObjectProvider<MeterRegistry> registries,
            ObjectProvider<ObservationRegistry> observations) {
        var telemetry =
                new WorkerTelemetry(
                        registries.getIfAvailable(),
                        observations.getIfAvailable(() -> ObservationRegistry.NOOP));
        var worker = new ManagedWorker(engine, properties.config(), telemetry);
        telemetry.bind(worker);
        return worker;
    }
}
