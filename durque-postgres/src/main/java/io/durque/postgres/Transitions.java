package io.durque.postgres;

import io.durque.Planner;
import io.durque.RunStatus;
import io.durque.StepStatus;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;

/** Applies a pure planner delta while the caller holds the run lock. No user code runs here. */
final class Transitions {
    private Transitions() {}
}
