package io.durque;

import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.regex.Pattern;

/** A validated DAG. Independent steps are ordered by name to make traversal reproducible. */
public final class Workflow {
    private static final Pattern NAME = Pattern.compile("[a-zA-Z][a-zA-Z0-9_.-]{0,127}");

    private final String name;
    private final int version;
    private final Map<String, Step> steps;
    private final String fingerprint;

    private Workflow(Builder builder) {
        name = builder.name;
        version = builder.version;
        steps = Collections.unmodifiableMap(topologicalOrder(builder.steps));
        fingerprint = digest(builder.revision);
    }

    public static Builder builder(String name, int version) {
        return new Builder(name, version);
    }

    public String name() {
        return name;
    }

    public int version() {
        return version;
    }

    /** Digest of the graph, options and explicit revision, not executable handler code. */
    public String fingerprint() {
        return fingerprint;
    }

    /** Immutable topological order, independent of declaration order. */
    public Map<String, Step> steps() {
        return steps;
    }

    public Step step(String name) {
        Step step = steps.get(name);
        if (step == null) {
            throw new IllegalArgumentException("unknown step: " + name);
        }
        return step;
    }

    static String requireName(String name) {
        if (name == null || !NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("name must match " + NAME.pattern() + ": " + name);
        }
        return name;
    }

    private static Map<String, Step> topologicalOrder(Map<String, Step> definitions) {
        var remaining = HashMap.<String, Integer>newHashMap(definitions.size());
        var successors = new HashMap<String, List<String>>();
        var ready = new PriorityQueue<String>();
        for (Step step : definitions.values()) {
            if (step.dependencies().isEmpty()) {
                ready.add(step.name());
            } else {
                remaining.put(step.name(), step.dependencies().size());
            }
            for (String dependency : step.dependencies()) {
                if (!definitions.containsKey(dependency)) {
                    throw new IllegalArgumentException(
                            step.name() + " depends on unknown step: " + dependency);
                }
                successors.computeIfAbsent(dependency, key -> new ArrayList<>()).add(step.name());
            }
        }
        var ordered = LinkedHashMap.<String, Step>newLinkedHashMap(definitions.size());
        while (!ready.isEmpty()) {
            String name = ready.remove();
            ordered.put(name, definitions.get(name));
            for (String successor : successors.getOrDefault(name, List.of())) {
                if (remaining.merge(successor, -1, Integer::sum) == 0) {
                    ready.add(successor);
                }
            }
        }
        if (ordered.size() != definitions.size()) {
            throw new IllegalArgumentException("workflow contains a dependency cycle");
        }
        return ordered;
    }

    // Length-prefixed fields keep user-supplied strings unambiguous. Both steps and edges
    // have canonical iteration orders; the hash never depends on map iteration or lambda identity.
    private String digest(String revision) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            try (var out =
                    new DataOutputStream(
                            new DigestOutputStream(OutputStream.nullOutputStream(), digest))) {
                writeText(out, name);
                out.writeInt(version);
                writeText(out, revision);
                out.writeInt(steps.size());
                for (Step step : steps.values()) {
                    writeText(out, step.name());
                    out.writeBoolean(step.compensation() != null);
                    out.writeInt(step.maxAttempts());
                    out.writeLong(step.backoff(1).toMillis());
                    out.writeLong(step.delay().toMillis());
                    out.writeLong(
                            step.speculateAfter() == null ? -1 : step.speculateAfter().toMillis());
                    writeText(out, step.bucket());
                    out.writeInt(step.cost());
                    // A negative input count tags a local checkpoint layout. Existing
                    // ordinary DAGs retain their exact on-disk fingerprint.
                    if (step.action() instanceof LocalChain
                            || step.compensation() instanceof LocalChain) {
                        out.writeInt(-1);
                        out.writeInt(step.action() instanceof LocalChain chain ? chain.size() : 0);
                        out.writeInt(
                                step.compensation() instanceof LocalChain undo ? undo.size() : 0);
                    }
                    out.writeInt(step.inputs.size());
                    for (var input : step.inputs) {
                        writeText(out, input.name());
                        writeText(out, input.route());
                    }
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException | IOException e) {
            throw new IllegalStateException("cannot fingerprint workflow", e);
        }
    }

    private static void writeText(DataOutputStream out, String value) throws IOException {
        if (value == null) {
            out.writeInt(-1);
        } else {
            out.writeInt(value.length());
            out.writeChars(value);
        }
    }

    public static final class Builder {
        private final String name;
        private final int version;
        private final Map<String, Step> steps = new HashMap<>();
        private String revision;

        private Builder(String name, int version) {
            this.name = requireName(name);
            if (version < 1) {
                throw new IllegalArgumentException("version must be positive");
            }
            this.version = version;
        }

        /**
         * Include a handler revision in the fingerprint. Publish a new version for incompatible
         * changes.
         */
        public Builder revision(String revision) {
            if (revision == null || revision.isBlank()) {
                throw new IllegalArgumentException("revision must be nonblank");
            }
            this.revision = revision;
            return this;
        }

        /** Snapshot a step. Its predecessors may be declared later. */
        public Builder step(Step.Builder builder) {
            if (builder == null) {
                throw new IllegalArgumentException("step is required");
            }
            Step step = builder.build();
            if (steps.putIfAbsent(step.name(), step) != null) {
                throw new IllegalArgumentException("duplicate step: " + step.name());
            }
            return this;
        }

        public Workflow build() {
            if (steps.isEmpty()) {
                throw new IllegalArgumentException("workflow requires at least one step");
            }
            return new Workflow(this);
        }
    }
}
