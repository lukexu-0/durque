package io.durque.postgres;

import io.durque.RunView;
import io.durque.internal.Text;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

/** Run access for one exact tenant. Runs outside that tenant behave as missing. */
public final class TenantRuns {
    private final DataSource source;
    private final Catalog catalog;
    private final String tenant;
    private final Runnable published;

    TenantRuns(DataSource source, Catalog catalog, String tenant, Runnable published) {
        Text.identifier(tenant, "tenant");
        this.source = source;
        this.catalog = catalog;
        this.tenant = tenant;
        this.published = published;
    }

    public Optional<RunView> find(UUID id) {
        return Db.read(source, c -> Runs.find(c, id, tenant));
    }

    public RunView at(UUID id, long revision) {
        return Db.read(source, c -> Runs.at(c, id, revision, tenant));
    }

    /** Read up to 500 revisions strictly after the cursor, starting at zero for the first page. */
    public HistoryPage history(UUID id, long after, int limit) {
        if (after < 0 || after == Long.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "after must be nonnegative and allow a next revision");
        }
        if (limit < 1 || limit > 500) {
            throw new IllegalArgumentException("limit must be between 1 and 500");
        }
        return Db.read(source, c -> Runs.history(c, id, tenant, after, limit));
    }

    /** Authorize the source revision before resolving the new key in the same transaction. */
    public UUID fork(UUID id, long revision, String newKey) {
        UUID child =
                Db.tx(
                        source,
                        c -> {
                            var parent = Runs.at(c, id, revision, tenant);
                            return Submissions.fork(c, catalog, parent, newKey);
                        });
        published.run();
        return child;
    }
}
