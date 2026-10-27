package io.durque.server;

import io.durque.Step;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.Workflow;
import java.sql.SQLException;
import java.time.Duration;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
final class OrderWorkflow {

    private static StepResult route(StepContext context) {
        String channel = context.input().equals("pickup") ? "pickup" : "ship";
        return StepResult.routed(channel, channel);
    }

    private static StepResult approve(StepContext context) {
        if (context.input().equals("decline")) {
            throw new IllegalStateException("Order declined");
        }
        return StepResult.complete("APPROVED");
    }
}
