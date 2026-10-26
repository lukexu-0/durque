package io.durque.spring;

import static java.util.Objects.requireNonNullElse;

import io.durque.WorkerConfig;
import java.time.Duration;
import java.util.UUID;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("durque.worker")
record WorkerProperties(
        @DefaultValue("true") boolean enabled,
        String id,
        Integer minConcurrency,
        Integer maxConcurrency,
        Duration lease,
        Duration pollInterval,
        Duration targetLatency) {
    WorkerConfig config() {
        var defaults = WorkerConfig.defaults(id == null ? UUID.randomUUID().toString() : id);
        return new WorkerConfig(
                defaults.id(),
                requireNonNullElse(minConcurrency, defaults.minConcurrency()),
                requireNonNullElse(maxConcurrency, defaults.maxConcurrency()),
                requireNonNullElse(lease, defaults.lease()),
                requireNonNullElse(pollInterval, defaults.pollInterval()),
                requireNonNullElse(targetLatency, defaults.targetLatency()));
    }
}
