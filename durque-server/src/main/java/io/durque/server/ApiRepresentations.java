package io.durque.server;

import com.fasterxml.jackson.annotation.JsonIncludeProperties;
import io.durque.HistoryEntry;
import io.durque.RunView;
import io.durque.StepView;
import org.springframework.boot.jackson.autoconfigure.JsonMapperBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.SerializationFeature;

/**
 * An SDK field is not automatically a public API field. Diagnostics stay inside the application.
 */
@Configuration(proxyBeanMethods = false)
class ApiRepresentations {
    @JsonIncludeProperties({
        "id",
        "tenant",
        "workflow",
        "version",
        "key",
        "input",
        "status",
        "revision",
        "parentId",
        "parentRevision",
        "createdAt",
        "updatedAt",
        "steps"
    })
    private interface Run {}

    @JsonIncludeProperties({"name", "status", "attempt", "output", "route", "dueAt"})
    private interface Step {}

    @JsonIncludeProperties({"revision", "at", "event", "step"})
    private interface Event {}

    @Bean
    static JsonMapperBuilderCustomizer publicViews() {
        // RunView uses an immutable map with JVM-dependent iteration order. Strong validators
        // must describe identical bytes across API replicas serving the same revision.
        return builder ->
                builder.enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                        .addMixIn(RunView.class, Run.class)
                        .addMixIn(StepView.class, Step.class)
                        .addMixIn(HistoryEntry.class, Event.class);
    }
}
