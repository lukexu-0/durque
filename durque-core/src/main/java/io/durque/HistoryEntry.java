package io.durque;

import java.time.Instant;

public record HistoryEntry(long revision, Instant at, String event, String step, String detail) {}
