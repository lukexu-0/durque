package io.durque;

import java.io.Serial;

public final class LostLeaseException extends IllegalStateException {
    @Serial private static final long serialVersionUID = 1L;

    public LostLeaseException(String message) {
        super(message);
    }
}
