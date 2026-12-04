package io.durque.benchmarks;

import static io.gatling.javaapi.core.CoreDsl.StringBody;
import static io.gatling.javaapi.core.CoreDsl.asLongAs;
import static io.gatling.javaapi.core.CoreDsl.jsonPath;
import static io.gatling.javaapi.core.CoreDsl.pause;
import static io.gatling.javaapi.core.CoreDsl.rampUsers;
import static io.gatling.javaapi.core.CoreDsl.scenario;
import static io.gatling.javaapi.core.CoreDsl.slo;
import static io.gatling.javaapi.http.HttpDsl.http;
import static io.gatling.javaapi.http.HttpDsl.status;

import io.gatling.javaapi.core.Simulation;
import java.time.Duration;
import java.util.UUID;

/** Each user submits one distinct order and waits for the shipping path to commit. */
public final class OrderSimulation extends Simulation {
    private static final String GROUP = "Submit to observed completion";
    private static final String RUNS = "/api/v1/runs";

    public OrderSimulation() {
        String baseUrl = System.getenv().getOrDefault("DURQUE_BENCH_URL", "http://127.0.0.1:8080");
        int users = setting("USERS", 100, 100_000);
        Duration ramp = Duration.ofSeconds(setting("RAMP_SECONDS", 10, 3600));
        Duration interval = Duration.ofMillis(setting("POLL_MS", 100, 5000));
        int maxPolls = setting("MAX_POLLS", 100, 1000);
        int httpP99 = setting("HTTP_P99_MS", 5000, 10_000);

        var submit =
                http("Submit order")
                        .post(RUNS)
                        .body(
                                StringBody(
                                        """
                                        {"tenant":"benchmark","workflow":"order","version":1,
                                         "key":"#{key}","input":"#{key}"}
                                        """))
                        .asJson()
                        .check(
                                status().is(202),
                                jsonPath("$.id")
                                        .transform(id -> UUID.fromString(id).toString())
                                        .saveAs("runId"));

        var poll =
                http("Poll order")
                        .get(RUNS + "/#{runId}")
                        .check(
                                status().is(200),
                                jsonPath("$.id").isEL("#{runId}"),
                                jsonPath("$.key").isEL("#{key}"),
                                jsonPath("$.input").isEL("#{key}"),
                                jsonPath("$.tenant").is("benchmark"),
                                jsonPath("$.workflow").is("order"),
                                jsonPath("$.version").ofInt().is(1),
                                jsonPath("$.status").in("RUNNING", "SUCCEEDED").saveAs("state"))
                        // A still-running order on the final poll is a failed HTTP check, not a
                        // silent exit.
                        .checkIf(session -> session.getInt("poll") + 1 >= maxPolls)
                        .then(jsonPath("$.status").is("SUCCEEDED"))
                        .checkIf(session -> "SUCCEEDED".equals(session.getString("state")))
                        .then(
                                jsonPath("$.steps.ship.status").is("SUCCEEDED"),
                                jsonPath("$.steps.pickup.status").is("SKIPPED"));

        var orders =
                scenario("Ship orders")
                        .exec(session -> session.set("key", UUID.randomUUID().toString()))
                        .group(GROUP)
                        .on(
                                submit,
                                asLongAs(
                                                session ->
                                                        !session.isFailed()
                                                                && !"SUCCEEDED"
                                                                        .equals(
                                                                                session.getString(
                                                                                        "state")),
                                                "poll")
                                        .on(pause(interval), poll));

        setUp(orders.injectOpen(rampUsers(users).during(ramp)))
                .protocols(http.baseUrl(baseUrl).disableCaching().disableFollowRedirect())
                .maxDuration(ramp.plus(interval.multipliedBy(maxPolls)).plusSeconds(20))
                .slos(
                        slo.requests().errorCount().is(0),
                        slo.group(GROUP).successCount().is(users),
                        slo.forEachRequest().responseTime().percentile(99).lte(httpP99));
    }

    private static int setting(String suffix, int fallback, int maximum) {
        String name = "DURQUE_BENCH_" + suffix;
        int value =
                Integer.parseInt(System.getenv().getOrDefault(name, Integer.toString(fallback)));
        if (value < 1 || value > maximum) {
            throw new IllegalArgumentException(name + " must be between 1 and " + maximum);
        }
        return value;
    }
}
