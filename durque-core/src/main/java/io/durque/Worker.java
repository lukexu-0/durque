package io.durque;

/** A running pool. Close it before closing its DataSource. */
public interface Worker extends AutoCloseable {
    int active();
}
