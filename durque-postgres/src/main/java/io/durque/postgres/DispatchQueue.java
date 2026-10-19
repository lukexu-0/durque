package io.durque.postgres;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** One poll of the queues this worker can serve. Tenant rows serialize quota checks and turns. */
final class DispatchQueue {
    private static final String CLOCK =
            """
            WITH moment AS MATERIALIZED (SELECT clock_timestamp() AS tick)
            """;

    static final String REFILLED =
            """
            least(b.capacity, b.tokens::numeric + greatest(0, extract(epoch FROM m.tick - b.updated_at))
                    * b.tokens_per_second::numeric)
            """;

    private static final String[] EMPTY = {};
    private final String[] fingerprints;
    private String[] blockedBuckets = EMPTY;
    private String[] blockedHedges = EMPTY;

    /**
     * A round stops at the first affordable head; only a completely unfunded round visits every
     * tenant.
     */
    static final class Round {
        private final List<Head> visited = new ArrayList<>();
        private int winner;
        private long rounds = Long.MAX_VALUE;
    }
}
