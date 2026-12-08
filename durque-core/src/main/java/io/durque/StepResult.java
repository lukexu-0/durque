package io.durque;

import io.durque.internal.Text;
import java.util.Objects;

/** Output, optional branch label, and a database write deferred until the fenced winner commits. */
public record StepResult(String output, String route, SqlEffect effect) {
    public StepResult {
        Text.validate(output, "output");
        Objects.requireNonNull(effect, "effect");
        if (route != null) {
            validateRoute(route);
        }
    }

    static void validateRoute(String route) {
        Text.validate(route, "route");
        if (route.isBlank()) {
            throw new IllegalArgumentException("route must be nonblank");
        }
    }

    public static StepResult complete(String output) {
        return new StepResult(output, null, SqlEffect.NONE);
    }

    public static StepResult routed(String route, String output) {
        return new StepResult(output, Objects.requireNonNull(route), SqlEffect.NONE);
    }

    public StepResult withEffect(SqlEffect write) {
        return new StepResult(output, route, write);
    }
}
