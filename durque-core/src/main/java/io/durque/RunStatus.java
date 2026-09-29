package io.durque;

public enum RunStatus {
    RUNNING,
    SUCCEEDED,
    COMPENSATING,
    COMPENSATED,
    FAILED,
    COMPENSATION_FAILED;

    public boolean terminal() {
        return this != RUNNING && this != COMPENSATING;
    }
}
