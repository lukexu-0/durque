package io.durque.postgres;

import io.durque.HistoryEntry;
import java.util.List;

/** Ordered revisions and the exclusive cursor for the next page, or null at the current end. */
public record HistoryPage(List<HistoryEntry> entries, Long nextAfter) {
    public HistoryPage {
        entries = List.copyOf(entries);
    }
}
