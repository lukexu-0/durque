package io.durque.postgres;

import io.durque.HistoryEntry;
import io.durque.RunStatus;
import io.durque.RunView;
import io.durque.StepStatus;
import io.durque.StepView;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;

/** A revision is a run header and the deltas of all affected steps, never a partial transition. */
final class Runs {
    private Runs() {}

    static List<HistoryEntry> history(Connection c, UUID id) throws SQLException {
        var entries =
                Db.list(
                        c,
                        """
                        SELECT revision, at, event, step, detail FROM durque.history
                        WHERE run_id = ? ORDER BY revision
                        """,
                        row ->
                                new HistoryEntry(
                                        row.getLong("revision"),
                                        Db.instant(row, "at"),
                                        row.getString("event"),
                                        row.getString("step"),
                                        row.getString("detail")),
                        id);
        if (entries.isEmpty()) {
            throw new NoSuchElementException("Unknown run: " + id);
        }
        return entries;
    }
}
