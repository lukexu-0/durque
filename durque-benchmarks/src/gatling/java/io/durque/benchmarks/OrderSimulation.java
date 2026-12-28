package io.durque.benchmarks;

import static io.gatling.javaapi.core.CoreDsl.StringBody;
import static io.gatling.javaapi.core.CoreDsl.asLongAs;
import static io.gatling.javaapi.core.CoreDsl.exitHereIfFailed;
import static io.gatling.javaapi.core.CoreDsl.jsonPath;
import static io.gatling.javaapi.core.CoreDsl.pause;
import static io.gatling.javaapi.core.CoreDsl.rampUsers;
import static io.gatling.javaapi.core.CoreDsl.scenario;
import static io.gatling.javaapi.core.CoreDsl.slo;
import static io.gatling.javaapi.http.HttpDsl.header;
import static io.gatling.javaapi.http.HttpDsl.http;
import static io.gatling.javaapi.http.HttpDsl.status;

import io.gatling.javaapi.core.CheckBuilder;
import io.gatling.javaapi.core.Session;
import io.gatling.javaapi.core.Simulation;
import io.gatling.javaapi.http.HttpRequestActionBuilder;
import java.io.IOException;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import org.slf4j.LoggerFactory;

/** Each user ships one distinct order, then verifies idempotency and the committed history. */
public final class OrderSimulation extends Simulation {
    private static final String GROUP = "Submit to observed completion";
    private static final String RUNS = "/api/v1/runs";
    private static final String REPLAY = "Replay completed order";
    private static final int REPLAYS = 2;
    private static final String LAST_PAGE = "Read final history revision";

    public OrderSimulation() {
        String baseUrl = baseUrl();
        String authorization = authorization();
        int users = setting("USERS", 100, 100_000);
        Duration ramp = Duration.ofSeconds(setting("RAMP_SECONDS", 10, 3600));
        Duration interval = Duration.ofMillis(setting("POLL_MS", 100, 5000));
        int maxPolls = setting("MAX_POLLS", 100, 1000);
        int httpP99 = setting("HTTP_P99_MS", 5000, 10_000);

        var order =
                StringBody(
                        """
                        {"tenant":"benchmark","workflow":"order","version":1,
                         "key":"#{key}","input":"#{key}"}
                        """);
        var submit =
                http("Submit order")
                        .post(RUNS)
                        .body(order)
                        .asJson()
                        .check(
                                status().is(202),
                                jsonPath("$.id").transform(OrderSimulation::runId).saveAs("runId"));
        var replay =
                http(REPLAY)
                        .post(RUNS)
                        .body(order)
                        .asJson()
                        .check(status().is(202), matchesSession("$.id", "runId"));

        var poll =
                http("Poll order")
                        .get(RUNS + "/#{runId}")
                        .check(
                                status().is(200),
                                matchesSession("$.id", "runId"),
                                matchesSession("$.key", "key"),
                                matchesSession("$.input", "key"),
                                jsonPath("$.tenant").is("benchmark").logActualValueInError(false),
                                jsonPath("$.workflow").is("order").logActualValueInError(false),
                                jsonPath("$.version").ofInt().is(1),
                                jsonPath("$.status").in("RUNNING", "SUCCEEDED").saveAs("state"))
                        // A still-running order on the final poll is a failed HTTP check, not a
                        // silent exit.
                        .checkIf(session -> session.getInt("poll") + 1 >= maxPolls)
                        .then(jsonPath("$.status").is("SUCCEEDED"))
                        .checkIf(session -> "SUCCEEDED".equals(session.getString("state")))
                        .then(
                                jsonPath("$.revision").ofLong().gte(2L).saveAs("revision"),
                                jsonPath("$.steps.*.checkpoint")
                                        .notExists()
                                        .logActualValueInError(false),
                                jsonPath("$.steps.*.error")
                                        .notExists()
                                        .logActualValueInError(false),
                                jsonPath("$.steps.ship.status").is("SUCCEEDED"),
                                jsonPath("$.steps.pickup.status").is("SKIPPED"));

        // Check the cursor, but never send credentials to a server-supplied URL.
        var penultimate =
                historyPage("Read history cursor", 1)
                        .check(
                                header("Link").count().is(1),
                                header("Link")
                                        .transformWithSession(OrderSimulation::isNextLink)
                                        .is(true));
        var last =
                historyPage(LAST_PAGE, 0)
                        .check(header("Link").notExists().logActualValueInError(false));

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
                                        .on(pause(interval), poll))
                        .exitHereIfFailed()
                        .repeat(REPLAYS)
                        .on(replay, exitHereIfFailed())
                        .exec(penultimate, exitHereIfFailed(), last);

        setUp(orders.injectOpen(rampUsers(users).during(ramp)))
                .protocols(
                        http.baseUrl(baseUrl)
                                .disableWarmUp()
                                .disableCaching()
                                .disableFollowRedirect()
                                .authorizationHeader(authorization))
                .maxDuration(ramp.plus(interval.multipliedBy(maxPolls)).plusSeconds(60))
                .slos(
                        slo.requests().errorCount().is(0),
                        slo.group(GROUP).successCount().is(users),
                        slo.request(REPLAY).successCount().is(users * REPLAYS),
                        slo.request(LAST_PAGE).successCount().is(users),
                        slo.forEachRequest().responseTime().percentile(99).lte(httpP99));
    }

    private static String runId(String value) {
        try {
            return UUID.fromString(value).toString();
        } catch (IllegalArgumentException invalid) {
            throw new IllegalArgumentException("Expected a run UUID");
        }
    }

    private static CheckBuilder matchesSession(String path, String name) {
        // Keep both the returned value and the expected tenant data out of failure reports.
        return jsonPath(path)
                .transformWithSession((actual, session) -> actual.equals(session.getString(name)))
                .is(true);
    }

    private static HttpRequestActionBuilder historyPage(String name, int fromLast) {
        return http(name)
                .get(session -> historyPath(session, fromLast))
                .check(
                        status().is(200),
                        jsonPath("$[*]").count().is(1),
                        jsonPath("$[0].revision")
                                .ofLong()
                                .is(session -> session.getLong("revision") - fromLast),
                        jsonPath("$[*].detail").notExists().logActualValueInError(false));
    }

    private static String historyPath(Session session, int fromLast) {
        long after = session.getLong("revision") - fromLast - 1;
        return RUNS + "/" + session.getString("runId") + "/history?after=" + after + "&limit=1";
    }

    private static boolean isNextLink(String link, Session session) {
        String expected = "<" + historyPath(session, 0) + ">; rel=";
        return link.equals(expected + "\"next\"") || link.equals(expected + "next");
    }

    private static String baseUrl() {
        try {
            var uri =
                    new URI(
                            System.getenv()
                                    .getOrDefault("DURQUE_BENCH_URL", "http://127.0.0.1:8080"));
            String host = uri.getHost();
            int port = uri.getPort();
            if (host == null
                    || host.contains("%")
                    || uri.getRawUserInfo() != null
                    || uri.getRawAuthority().endsWith(":")
                    || port == 0
                    || port > 65535
                    || !("".equals(uri.getRawPath()) || "/".equals(uri.getRawPath()))
                    || uri.getRawQuery() != null
                    || uri.getRawFragment() != null) {
                throw new IllegalArgumentException();
            }
            if ("https".equalsIgnoreCase(uri.getScheme())) {
                return "https://" + uri.getRawAuthority();
            }
            if ("http".equalsIgnoreCase(uri.getScheme())) {
                // Pin localhost to a literal rather than trusting a resolver for plaintext auth.
                InetAddress ip =
                        InetAddress.ofLiteral(
                                "localhost".equalsIgnoreCase(host) ? "127.0.0.1" : host);
                if (ip.isLoopbackAddress()) {
                    return new URI("http", null, ip.getHostAddress(), port, null, null, null)
                            .toString();
                }
            }
        } catch (IllegalArgumentException | URISyntaxException invalid) {
            // URI parser errors can include credentials from an invalid URL.
        }
        throw new IllegalArgumentException(
                "DURQUE_BENCH_URL must be an HTTPS or loopback HTTP origin");
    }

    private static String authorization() {
        if (LoggerFactory.getLogger("io.gatling.http.engine.response").isDebugEnabled()) {
            throw new IllegalStateException(
                    "Disable Gatling HTTP tracing before using a bearer token");
        }
        Path path = Path.of(System.getenv().getOrDefault("DURQUE_BENCH_TOKEN_FILE", ""));
        if (!path.isAbsolute() || !Files.isRegularFile(path)) {
            throw new IllegalArgumentException(
                    "Set DURQUE_BENCH_TOKEN_FILE to an absolute file path");
        }
        try (var source = Files.newInputStream(path)) {
            String value = new String(source.readNBytes(66), StandardCharsets.US_ASCII);
            if (!value.matches("[0-9a-f]{64}\n?")) {
                throw new IllegalArgumentException("Invalid benchmark bearer token file");
            }
            return "Bearer " + value.substring(0, 64);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Cannot read DURQUE_BENCH_TOKEN_FILE");
        }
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
