package io.durque;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Pure orchestration over a consistent snapshot, shared by durable execution and simulation. */
public final class Planner {
    private Planner() {}

    /** The next run status and only the steps whose status must change. */
    public record Plan(RunStatus status, Map<String, StepStatus> changes) {
        public Plan {
            if (status == null || changes == null) {
                throw new IllegalArgumentException("status and changes are required");
            }
            changes =
                    changes.isEmpty()
                            ? Map.of()
                            : Collections.unmodifiableMap(new LinkedHashMap<>(changes));
        }
    }
}
