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
    @Bean
    Workflow order(DataSource dataSource) {
        Flyway.configure()
                .dataSource(dataSource)
                .schemas("order_demo")
                .locations("classpath:order-demo")
                .load()
                .migrate();

        return Workflow.builder("order", 1)
                .revision("reservations-v1")
                .step(
                        Step.named("reserve", ctx -> reservation(ctx, "RESERVED"))
                                .compensate(ctx -> reservation(ctx, "RELEASED")))
                .step(Step.named("route", OrderWorkflow::route))
                .step(
                        Step.named("approve", OrderWorkflow::approve)
                                .after("reserve", "route")
                                .retry(1, Duration.ZERO))
                .step(
                        Step.named("ship", ctx -> StepResult.complete("SHIPPED"))
                                .after("approve")
                                .when("route", "ship"))
                .step(
                        Step.named("pickup", ctx -> StepResult.complete("READY_FOR_PICKUP"))
                                .after("approve")
                                .when("route", "pickup"))
                .step(
                        Step.named("confirm", OrderWorkflow::confirm)
                                .after("ship", "pickup")
                                .delay(Duration.ofMillis(150)))
                .build();
    }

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

    private static StepResult confirm(StepContext context) {
        var outputs = context.outputs();
        return reservation(context, outputs.getOrDefault("pickup", outputs.get("ship")));
    }

    private static StepResult reservation(StepContext context, String state) {
        // A fork can inherit a successful reserve step, but never its parent's business row.
        // Confirmation can create the fork's own row; release must undo an actual reservation.
        return StepResult.complete(state)
                .withEffect(connection -> {
                    try (var statement =
                            connection.prepareStatement(
                                    """
                                    MERGE INTO order_demo.reservations AS r
                                    USING (VALUES (?, ?, ?, ?)) AS requested(run_id, tenant, order_id, state)
                                    ON r.run_id = requested.run_id
                                    WHEN MATCHED AND r.state = 'RESERVED' AND requested.state <> 'RESERVED' THEN
                                        UPDATE SET state = requested.state, updated_at = clock_timestamp()
                                    WHEN NOT MATCHED AND requested.state <> 'RELEASED' THEN
                                        INSERT (run_id, tenant, order_id, state)
                                        VALUES (requested.run_id, requested.tenant, requested.order_id, requested.state)
                                    """)) {
                        statement.setObject(1, context.runId());
                        statement.setString(2, context.tenant());
                        statement.setString(3, context.input());
                        statement.setString(4, state);
                        if (statement.executeUpdate() != 1) {
                            throw new SQLException("Invalid reservation transition to " + state);
                        }
                    }
                });
    }
}
