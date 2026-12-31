package io.durque.benchmarks;

/** A durable workflow implementation on a private database, with one producer. */
interface Contender extends AutoCloseable {
    /** Return the durable ID, not the workflow result. */
    String submit(String key) throws Exception;

    /** Given one text[] of IDs, return (id, succeeded) for committed terminal rows only. */
    String completions();

    /** Validate persisted work, including warmup, outside the measurement window. */
    void verify(int submitted) throws Exception;

    @Override
    void close();
}
