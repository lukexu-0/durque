package io.durque;

import java.io.Serial;

/** An application-supplied transactional effect failed before the engine attempted to commit. */
public final class EffectException extends DurqueException {
    @Serial private static final long serialVersionUID = 1L;

    public EffectException(Throwable cause) {
        super("Step SQL effect failed: " + cause.getMessage(), cause);
    }
}
