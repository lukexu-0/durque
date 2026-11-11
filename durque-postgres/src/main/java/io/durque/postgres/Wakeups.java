package io.durque.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

final class Wakeups {
    private Wakeups() {}

    record Deadline(Instant at, Duration delay) {}
}
