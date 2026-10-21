package io.durque.postgres;

import io.durque.Checkpointer;
import io.durque.EffectException;
import io.durque.LostLeaseException;
import io.durque.SqlEffect;
import io.durque.StepContext;
import io.durque.StepResult;
import io.durque.Workflow;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Objects;

/**
 * Only this boundary authorizes business writes. A run lock serializes forks of the execution path.
 */
final class Attempts {
    private Attempts() {}
}
