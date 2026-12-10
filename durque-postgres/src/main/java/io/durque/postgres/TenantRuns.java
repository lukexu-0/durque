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
}
