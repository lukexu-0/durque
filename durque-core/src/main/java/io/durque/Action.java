package io.durque;

/** Computation may run more than once. Defer local database writes to the returned result. */
@FunctionalInterface
public interface Action {
    StepResult run(StepContext context) throws Exception;
}
