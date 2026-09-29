package io.durque;

import java.io.Serial;

public final class IdempotencyConflictException extends IllegalArgumentException {
    @Serial private static final long serialVersionUID = 1L;

    public IdempotencyConflictException(String message) {
        super(message);
    }
}
