package io.durque.scheduling;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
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
    private final List<Timer<K>> tails = new ArrayList<>(Collections.nCopies(LEVELS * SLOTS, null));
    private final BitSet occupied = new BitSet(LEVELS * SLOTS);
    private final TreeMap<Instant, Timer<K>> current = new TreeMap<>();
    private long cursor;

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
        Timer<K> timer = new Timer<>(key, deadline, tickOf(deadline));
        unlink(scheduled.put(key, timer));
        place(timer);
    }

    public synchronized boolean cancel(K key) {
        if (key == null) {
            throw new IllegalArgumentException("A key is required");
        }
        return unlink(scheduled.remove(key));
    }

    /** Returns and removes deadlines at or before now, in deadline then scheduling order. */
    public synchronized List<K> advance(Instant now) {
        if (now == null) {
            throw new IllegalArgumentException("An instant is required");
        }
        long target = tickOf(now);
        if (target > cursor) {
            cascade(target);
        }
        // A clock rollback never rewinds the wheel, but still bounds what can be emitted.
        if (current.isEmpty() || current.firstKey().isAfter(now)) {
            return List.of();
        }
        List<K> due = new ArrayList<>();
        for (var iterator = current.values().iterator(); iterator.hasNext(); ) {
            Timer<K> tail = iterator.next();
            if (tail.deadline.isAfter(now)) {
                break;
            }
            iterator.remove();
            for (Timer<K> timer = tail.drain(); timer != null; timer = timer.next) {
                scheduled.remove(timer.key);
                due.add(timer.key);
            }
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
        Timer<K> tail;
        if (timer.tick <= cursor) {
            tail = current.put(timer.deadline, timer);
        } else {
            int slot = slot(timer.tick);
            tail = tails.set(slot, timer);
            if (tail == null) {
                occupied.set(slot);
            }
        }
        if (tail == null) {
            timer.next = timer;
            timer.previous = timer;
        } else {
            timer.previous = tail;
            timer.next = tail.next;
            timer.next.previous = timer;
            tail.next = timer;
        }
    }

    private boolean unlink(Timer<K> timer) {
        if (timer == null) {
            return false;
        }
        boolean only = timer.next == timer;
        if (timer.tick <= cursor) {
            if (only) {
                current.remove(timer.deadline);
            } else {
                current.replace(timer.deadline, timer, timer.previous);
            }
        } else {
            int slot = slot(timer.tick);
            if (only) {
                occupied.clear(slot);
            }
            if (tails.get(slot) == timer) {
                tails.set(slot, only ? null : timer.previous);
            }
        }
        timer.previous.next = timer.next;
        timer.next.previous = timer.previous;
        return true;
    }

    private void cascade(long target) {
        // All lower levels and the differing digit up to target are crossed. A surviving
        // timer moves strictly down, so scanning occupied slots upwards visits it only once.
        int last = slot(target);
        cursor = target;
        for (int i = occupied.nextSetBit(0); i >= 0 && i <= last; i = occupied.nextSetBit(i + 1)) {
            occupied.clear(i);
            Timer<K> timer = tails.set(i, null).drain();
            while (timer != null) {
                Timer<K> next = timer.next;
                place(timer);
                timer = next;
            }
        }
    }

    // Each slot and exact deadline is a FIFO ring. Equal deadlines travel together, so
    // draining from the oldest preserves scheduling order through every cascade.
    private static final class Timer<K> {
        final K key;
        final Instant deadline;
        final long tick;
        Timer<K> previous;
        Timer<K> next;

        Timer(K key, Instant deadline, long tick) {
            this.key = key;
            this.deadline = deadline;
            this.tick = tick;
        }

        Timer<K> drain() {
            Timer<K> first = next;
            next = null;
            return first;
        }
    }
}
