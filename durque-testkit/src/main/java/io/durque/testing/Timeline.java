package io.durque.testing;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Comparator;
import java.util.Random;
import java.util.TreeSet;

/** Link changes precede work; dispatch sees every event at the current instant. */
final class Timeline implements InstantSource {
    private final Random random;
    private long sequence;
    private Instant now = Instant.EPOCH;
}
