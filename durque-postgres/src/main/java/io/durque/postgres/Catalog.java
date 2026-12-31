package io.durque.postgres;

import io.durque.Step;
import io.durque.Workflow;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;

/** Immutable, process-local handlers indexed by the version saved on each run. */
final class Catalog {
    private record Key(String name, int version) {}

    /** Parallel columns for a single unnest, shared by all submissions of this definition. */
    static final class Definition {
        final Workflow workflow;
        final String[] names;
        final Long[] initialDelayMs;
        final int[] costs;
        final String[] buckets;
        final Long[] speculateMs;
        final Map<String, Step> chain;

        Definition(Workflow workflow) {
            this.workflow = workflow;
            int count = workflow.steps().size();
            names = new String[count];
            initialDelayMs = new Long[count];
            costs = new int[count];
            buckets = new String[count];
            speculateMs = new Long[count];
            int i = 0;
            for (var step : workflow.steps().values()) {
                names[i] = step.name();
                // Only roots have a deadline at submission. Zero is ready immediately.
                if (step.dependencies().isEmpty()) {
                    initialDelayMs[i] = step.delay().toMillis();
                }
                costs[i] = step.cost();
                buckets[i] = step.bucket();
                if (step.speculateAfter() != null) {
                    speculateMs[i] = step.speculateAfter().toMillis();
                }
                i++;
            }
            chain = chain(workflow);
        }

        // A success on an unconditional chain has exactly one precomputable delta:
        // release the next stage or finish. Branches, joins and hedges need a fresh snapshot.
        private static Map<String, Step> chain(Workflow workflow) {
            var successors = HashMap.<String, Step>newHashMap(workflow.steps().size() - 1);
            String previous = null;
            for (var step : workflow.steps().values()) {
                if (!step.conditions().isEmpty() || step.speculateAfter() != null) {
                    return null;
                }
                if (previous != null) {
                    if (step.dependencies().size() != 1
                            || !step.dependencies().contains(previous)) {
                        return null;
                    }
                    successors.put(previous, step);
                }
                previous = step.name();
            }
            return Map.copyOf(successors);
        }
    }

    private final Map<Key, Definition> versions;
    private final Map<String, Definition> latest;
    private final String[] fingerprints;
    private final String[] chains;

    Catalog(Collection<Workflow> workflows) {
        var index = new HashMap<Key, Definition>();
        var current = new HashMap<String, Definition>();
        for (var workflow : workflows) {
            var key = new Key(workflow.name(), workflow.version());
            var definition = new Definition(workflow);
            if (index.putIfAbsent(key, definition) != null) {
                throw new IllegalArgumentException("Duplicate workflow: " + key);
            }
            current.merge(
                    workflow.name(),
                    definition,
                    (a, b) -> a.workflow.version() > b.workflow.version() ? a : b);
        }
        versions = Map.copyOf(index);
        latest = Map.copyOf(current);
        fingerprints =
                versions.values().stream()
                        .map(d -> d.workflow.fingerprint())
                        .toArray(String[]::new);
        chains =
                versions.values().stream()
                        .filter(d -> d.chain != null)
                        .map(d -> d.workflow.fingerprint())
                        .toArray(String[]::new);
    }

    String[] fingerprints() {
        return fingerprints;
    }

    String[] chains() {
        return chains;
    }

    Definition definition(String name, int version) {
        return version == 0 ? latest.get(name) : versions.get(new Key(name, version));
    }

    Workflow find(String name, int version) {
        var definition = definition(name, version);
        return definition == null ? null : definition.workflow;
    }

    Workflow require(String name, int version) {
        return requireDefinition(name, version).workflow;
    }

    Definition requireDefinition(String name, int version) {
        var definition = definition(name, version);
        if (definition == null) {
            throw new NoSuchElementException("No registered workflow: " + name + " v" + version);
        }
        return definition;
    }
}
