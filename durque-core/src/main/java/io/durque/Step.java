package io.durque;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/** An immutable step definition. A condition is also a dependency, never an alternative to one. */
public final class Step {
    private static final Duration MAX_BACKOFF = Duration.ofDays(1);
    private static final Duration MAX_TIMER = Duration.ofDays(365);

    private final String name;
    private final Action action;
    private final Set<String> dependencies;
    private final Map<String, String> conditions;
    private final Action compensation;
    private final int maxAttempts;
    private final Duration initialBackoff;
    private final Duration delay;
    private final Duration speculateAfter;
    private final String bucket;
    private final int cost;

    record Input(String name, String route) {}

    final List<Input> inputs;

    private Step(Builder b) {
        if (b.action instanceof LocalChain && b.speculateAfter != null) {
            throw new IllegalArgumentException("Local chains require an exclusive step");
        }
        name = b.name;
        action = b.action;
        dependencies =
                b.dependencies.size() <= 1
                        ? Set.copyOf(b.dependencies)
                        : Collections.unmodifiableSet(new TreeSet<>(b.dependencies));
        conditions =
                b.conditions.size() <= 1
                        ? Map.copyOf(b.conditions)
                        : Collections.unmodifiableMap(new TreeMap<>(b.conditions));
        inputs = dependencies.stream().map(id -> new Input(id, conditions.get(id))).toList();
        compensation = b.compensation;
        maxAttempts = b.maxAttempts;
        initialBackoff = b.initialBackoff;
        delay = b.delay;
        speculateAfter = b.speculateAfter;
        bucket = b.bucket;
        cost = b.cost;
    }

    public static Builder named(String name, Action action) {
        return new Builder(name, action);
    }

    public String name() {
        return name;
    }

    public Action action() {
        return action;
    }

    public Set<String> dependencies() {
        return dependencies;
    }

    public Map<String, String> conditions() {
        return conditions;
    }

    public Action compensation() {
        return compensation;
    }

    public int maxAttempts() {
        return maxAttempts;
    }

    /** Exponential delay after a one-based failed attempt, saturating at one day. */
    public Duration backoff(int failedAttempt) {
        if (failedAttempt < 1) {
            throw new IllegalArgumentException("failedAttempt must be positive");
        }
        int shift = failedAttempt - 1;
        if (shift == 0 || initialBackoff.isZero()) {
            return initialBackoff;
        }
        long millis = initialBackoff.toMillis();
        if (shift >= Long.SIZE || millis > (MAX_BACKOFF.toMillis() >>> shift)) {
            return MAX_BACKOFF;
        }
        return Duration.ofMillis(millis << shift);
    }

    public Duration delay() {
        return delay;
    }

    public Duration speculateAfter() {
        return speculateAfter;
    }

    public String bucket() {
        return bucket;
    }

    public int cost() {
        return cost;
    }

    public static final class Builder {
        private final String name;
        private final Action action;
        private final Set<String> dependencies = new TreeSet<>();
        private final Map<String, String> conditions = new TreeMap<>();
        private Action compensation;
        private int maxAttempts = 3;
        private Duration initialBackoff = Duration.ofSeconds(1);
        private Duration delay = Duration.ZERO;
        private Duration speculateAfter;
        private String bucket;
        private int cost = 1;

        private Builder(String name, Action action) {
            this.name = Workflow.requireName(name);
            if (action == null) {
                throw new IllegalArgumentException("action is required");
            }
            this.action = action;
        }

        /** Wait for all predecessors. An unconditional join tolerates some skipped branches. */
        public Builder after(String... names) {
            if (names == null || names.length == 0) {
                throw new IllegalArgumentException("after requires at least one predecessor");
            }
            for (String predecessor : names) {
                dependencies.add(Workflow.requireName(predecessor));
            }
            return this;
        }

        /**
         * Require this predecessor to succeed on the specified route. All conditions must match.
         */
        public Builder when(String predecessor, String route) {
            Workflow.requireName(predecessor);
            StepResult.validateRoute(route);
            String existing = conditions.putIfAbsent(predecessor, route);
            if (existing != null && !existing.equals(route)) {
                throw new IllegalArgumentException("conflicting routes for " + predecessor);
            }
            dependencies.add(predecessor);
            return this;
        }

        /**
         * Undo a completed step on run failure. Partial checkpoint effects are not undone
         * automatically.
         */
        public Builder compensate(Action action) {
            if (action == null) {
                throw new IllegalArgumentException("compensation is required");
            }
            compensation = action;
            return this;
        }

        /**
         * Attempts include the first execution. The initial backoff is in whole milliseconds, up to
         * one day.
         */
        public Builder retry(int maxAttempts, Duration initialBackoff) {
            if (maxAttempts < 1) {
                throw new IllegalArgumentException("maxAttempts must be positive");
            }
            this.initialBackoff = duration(initialBackoff, MAX_BACKOFF, "initialBackoff");
            this.maxAttempts = maxAttempts;
            return this;
        }

        /** Delay initial eligibility by up to 365 days, in whole milliseconds. */
        public Builder delay(Duration duration) {
            delay = duration(duration, MAX_TIMER, "delay");
            return this;
        }

        /** Permit a concurrent attempt after a positive interval of up to 365 days. */
        public Builder speculateAfter(Duration duration) {
            if (duration(duration, MAX_TIMER, "speculateAfter").isZero()) {
                throw new IllegalArgumentException("speculateAfter must be positive");
            }
            speculateAfter = duration;
            return this;
        }

        public Builder bucket(String name) {
            bucket = Workflow.requireName(name);
            return this;
        }

        public Builder cost(int cost) {
            if (cost < 1 || cost > 100) {
                throw new IllegalArgumentException("cost must be in 1..100");
            }
            this.cost = cost;
            return this;
        }

        private static Duration duration(Duration value, Duration limit, String field) {
            if (value == null
                    || value.isNegative()
                    || value.compareTo(limit) > 0
                    || value.getNano() % 1_000_000 != 0) {
                throw new IllegalArgumentException(
                        field + " must be in whole milliseconds from zero to " + limit);
            }
            return value;
        }

        Step build() {
            return new Step(this);
        }
    }
}
