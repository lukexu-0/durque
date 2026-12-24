package io.durque;

/** A running pool. Close it before closing its DataSource. */
public interface Worker extends AutoCloseable {
    int active();

    int limit();

    /** Supply a downstream health signal independent of observed action latency. */
    void healthy(boolean healthy);

    /** True only after admission, handlers, renewals and teardown have all ended. */
    boolean isTerminated();

    @Override
    void close();
}
