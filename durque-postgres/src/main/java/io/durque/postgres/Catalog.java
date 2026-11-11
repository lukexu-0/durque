package io.durque.postgres;

import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;

/** Immutable, process-local handlers indexed by the version saved on each run. */
final class Catalog {
    private record Key(String name, int version) {}

    private final Map<Key, Workflow> versions;
    private final Map<String, Workflow> latest;
    private final String[] fingerprints;

    Catalog(Collection<Workflow> workflows) {
        var index = new HashMap<Key, Workflow>();
        var current = new HashMap<String, Workflow>();
        for (var workflow : workflows) {
            var key = new Key(workflow.name(), workflow.version());
            if (index.putIfAbsent(key, workflow) != null) {
                throw new IllegalArgumentException("Duplicate workflow: " + key);
            }
            current.merge(workflow.name(), workflow, (a, b) -> a.version() > b.version() ? a : b);
        }
        versions = Map.copyOf(index);
        latest = Map.copyOf(current);
        fingerprints = versions.values().stream().map(Workflow::fingerprint).toArray(String[]::new);
    }

    String[] fingerprints() {
        return fingerprints;
    }

    Workflow require(String name, int version) {
        var workflow = version == 0 ? latest.get(name) : versions.get(new Key(name, version));
        if (workflow == null) {
            throw new NoSuchElementException("No registered workflow: " + name + " v" + version);
        }
        return workflow;
    }

    /** Returns true only when this transaction provisionally introduced the version. */
    static boolean pin(Connection c, Workflow workflow) throws SQLException {
        int inserted =
                Db.update(
                        c,
                        """
                        INSERT INTO durque.definitions (workflow, version, fingerprint) VALUES (?, ?, ?)
                        ON CONFLICT DO NOTHING
                        """,
                        workflow.name(),
                        workflow.version(),
                        workflow.fingerprint());
        if (inserted == 0
                && Db.one(
                                c,
                                """
                                SELECT 1 FROM durque.definitions WHERE workflow = ? AND version = ? AND fingerprint = ?
                                """,
                                row -> true,
                                workflow.name(),
                                workflow.version(),
                                workflow.fingerprint())
                        .isEmpty()) {
            throw new IllegalArgumentException(
                    "Workflow "
                            + workflow.name()
                            + " v"
                            + workflow.version()
                            + " has changed. Publish changes under a new version.");
        }
        return inserted == 1;
    }

    static void discardUnpublished(Connection c, Workflow workflow) throws SQLException {
        // Only called for a definition inserted by this submission, before it was ever visible.
        Db.update(
                c,
                "DELETE FROM durque.definitions WHERE workflow = ? AND version = ?",
                workflow.name(),
                workflow.version());
    }
}
