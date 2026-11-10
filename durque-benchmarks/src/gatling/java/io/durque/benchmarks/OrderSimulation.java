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

    private static int setting(String suffix, int fallback, int maximum) {
        String name = "DURQUE_BENCH_" + suffix;
        int value = Integer.parseInt(System.getenv().getOrDefault(name, Integer.toString(fallback)));
        if (value < 1 || value > maximum) {
            throw new IllegalArgumentException(name + " must be between 1 and " + maximum);
        }
        return value;
    }
}
