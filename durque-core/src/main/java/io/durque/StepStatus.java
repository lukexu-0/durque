package io.durque;

public enum StepStatus {
    WAITING,
    READY,
    RUNNING,
    SUCCEEDED,
    SKIPPED,
    FAILED,
    CANCELLED,
    COMPENSATION_READY,
    COMPENSATING,
    COMPENSATED,
    COMPENSATION_FAILED
}
