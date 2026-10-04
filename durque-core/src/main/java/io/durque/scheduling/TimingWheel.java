package io.durque.scheduling;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableSet;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

/**
 * Thread-safe keyed timers. Ticks control bucketing, not precision: the current tick is ordered by
 * exact deadline. No clock or background thread is required.
 */
public final class TimingWheel<K> {
    private static final int BITS = 6;
    private static final int SLOTS = 1 << BITS;
    private static final int MASK = SLOTS - 1;
    private static final int LEVELS = (Long.SIZE + BITS - 1) / BITS;

    private final Instant start;
    private final long tickNanos;
    private final Map<K, Timer<K>> scheduled = new HashMap<>();
    private final List<Timer<K>> heads = new ArrayList<>(Collections.nCopies(LEVELS * SLOTS, null));
    private final NavigableSet<Timer<K>> current =
            new TreeSet<>(
                    Comparator.comparing((Timer<K> timer) -> timer.deadline)
                            .thenComparingLong(timer -> timer.sequence));
    private long cursor;
    private long sequence;

    public TimingWheel(Duration tick, Instant start) {
        if (tick == null || !tick.isPositive() || start == null) {
            throw new IllegalArgumentException("A positive tick and start instant are required");
        }
        this.start = start;
        this.tickNanos = TimeUnit.NANOSECONDS.convert(tick);
    }

    /** Replaces the key's previous deadline, including its position among equal deadlines. */
    public synchronized void schedule(K key, Instant deadline) {
        if (key == null || deadline == null) {
            throw new IllegalArgumentException("A key and deadline are required");
        }
        Timer<K> timer = new Timer<>(key, deadline, tickOf(deadline), sequence++);
        Timer<K> previous = scheduled.put(key, timer);
        if (previous != null) {
            unlink(previous);
        }
        place(timer);
    }

    public synchronized boolean cancel(K key) {
        if (key == null) {
            throw new IllegalArgumentException("A key is required");
        }
        Timer<K> timer = scheduled.remove(key);
        if (timer == null) {
            return false;
        }
        unlink(timer);
        return true;
    }

    /** Returns and removes deadlines at or before now, in deadline then scheduling order. */
    public synchronized List<K> advance(Instant now) {
        if (now == null) {
            throw new IllegalArgumentException("An instant is required");
        }
        long target = tickOf(now);
        if (target > cursor) {
            long previous = cursor;
            cursor = target;
            if (!scheduled.isEmpty()) {
                cascade(previous, target);
            }
        }
        // A clock rollback never rewinds the wheel, but still bounds what can be emitted.
        if (current.isEmpty() || current.first().deadline.isAfter(now)) {
            return List.of();
        }
        List<K> due = new ArrayList<>();
        for (var iterator = current.iterator(); iterator.hasNext(); ) {
            Timer<K> timer = iterator.next();
            if (timer.deadline.isAfter(now)) {
                break;
            }
            iterator.remove();
            scheduled.remove(timer.key);
            due.add(timer.key);
        }
        return due;
    }

    public synchronized int size() {
        return scheduled.size();
    }

    private long tickOf(Instant instant) {
        // Saturation beyond the nanosecond range only coalesces distant buckets. The original
        // Instant remains authoritative even if multiple centuries share the last tick.
        return TimeUnit.NANOSECONDS.convert(Duration.between(start, instant)) / tickNanos;
    }

    // Each level represents one base-64 digit. The highest differing digit is strictly ahead
    // of the cursor, and stays the same until that slot is crossed.
    private int slot(long tick) {
        int level = (Long.SIZE - 1 - Long.numberOfLeadingZeros(cursor ^ tick)) / BITS;
        return level * SLOTS + (int) ((tick >>> (level * BITS)) & MASK);
    }

    private void place(Timer<K> timer) {
        if (timer.tick <= cursor) {
            current.add(timer);
            return;
        }
        timer.next = heads.set(slot(timer.tick), timer);
        if (timer.next != null) {
            timer.next.previous = timer;
        }
    }

    private void unlink(Timer<K> timer) {
        if (timer.tick <= cursor) {
            current.remove(timer);
            return;
        }
        if (timer.previous == null) {
            heads.set(slot(timer.tick), timer.next);
        } else {
            timer.previous.next = timer.next;
        }
        if (timer.next != null) {
            timer.next.previous = timer.previous;
        }
    }

    private void cascade(long from, long to) {
        // Visit each crossed slot at most once, even across many revolutions. Drain low levels
        // first so a timer moved down relative to the new cursor cannot be visited again.
        for (int base = 0; from != to; base += SLOTS) {
            int first = (int) (from & MASK) + 1;
            int last = (from >>> BITS) == (to >>> BITS) ? (int) (to & MASK) : MASK;
            for (int digit = first; digit <= last; digit++) {
                Timer<K> timer = heads.set(base + digit, null);
                while (timer != null) {
                    Timer<K> next = timer.next;
                    timer.previous = null;
                    timer.next = null;
                    place(timer);
                    timer = next;
                }
            }
            from >>>= BITS;
            to >>>= BITS;
        }
    }

    // Intrusive links allow cancellation without scanning a slot or retaining stale entries.
    private static final class Timer<K> {
        final K key;
        final Instant deadline;
        final long tick;
        final long sequence;
        Timer<K> previous;
        Timer<K> next;

        Timer(K key, Instant deadline, long tick, long sequence) {
            this.key = key;
            this.deadline = deadline;
            this.tick = tick;
            this.sequence = sequence;
        }
    }
}
