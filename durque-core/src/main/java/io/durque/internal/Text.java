package io.durque.internal;

/** Keep text round-trippable through a UTF-8 PostgreSQL database, including idempotency keys. */
public final class Text {
    private Text() {}

    public static void identifier(String value, String field) {
        validate(value, field);
        if (value.isBlank() || value.length() > 128) {
            throw new IllegalArgumentException(
                    field + " must be nonblank and at most 128 characters");
        }
    }

    public static void validate(String value, String field) {
        if (value == null) {
            throw new IllegalArgumentException(field + " must not be null");
        }
        // Unpaired UTF-16 surrogates would otherwise silently turn into '?' during JDBC encoding.
        int index = 0;
        while (index < value.length()) {
            int point = value.codePointAt(index);
            if (point == 0
                    || (point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE)) {
                throw new IllegalArgumentException(
                        field + " must be valid Unicode text without NUL");
            }
            index += Character.charCount(point);
        }
    }
}
