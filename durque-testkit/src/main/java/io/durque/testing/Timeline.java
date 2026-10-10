package io.durque.testing;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Comparator;
import java.util.Random;
import java.util.TreeSet;

/** Link changes precede work; dispatch sees every event at the current instant. */
final class Timeline implements InstantSource {
    enum Phase {
        LINK,
        RECONCILE,
        WORK,
        DISPATCH
    }

    record Ticket(Instant time, Phase phase, long tie, long sequence, Runnable task) {}

    private final TreeSet<Ticket> queue =
            new TreeSet<>(
                    Comparator.comparing(Ticket::time)
                            .thenComparing(Ticket::phase)
                            .thenComparingLong(Ticket::tie)
                            .thenComparingLong(Ticket::sequence));
    private final Random random;
    private long sequence;
    private Instant now = Instant.EPOCH;

    Timeline(long seed) {
        random = new Random(seed);
    }

    @Override
    public Instant instant() {
        return now;
    }

    Ticket schedule(Duration delay, Phase phase, Runnable task) {
        Ticket ticket = new Ticket(now.plus(delay), phase, random.nextLong(), sequence++, task);
        queue.add(ticket);
        return ticket;
    }

    void cancel(Ticket ticket) {
        if (ticket != null) {
            queue.remove(ticket);
        }
    }

    void advance(Instant until) {
        while (!queue.isEmpty() && (until == null || !queue.first().time().isAfter(until))) {
            Ticket next = queue.removeFirst();
            now = next.time();
            next.task().run();
        }
        if (until != null) {
            now = until;
        }
    }
}
