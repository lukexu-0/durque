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

    Collection<Workflow> all() {
        return versions.values();
    }

    String[] fingerprints() {
        return fingerprints;
    }
}
