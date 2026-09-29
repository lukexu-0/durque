package io.durque;

import java.io.Serial;

/** The store could not finish an operation. A lost acknowledgement can have an unknown outcome. */
public class DurqueException extends RuntimeException {
    @Serial private static final long serialVersionUID = 1L;

    public DurqueException(String message, Throwable cause) {
        super(message, cause);
    }
}
