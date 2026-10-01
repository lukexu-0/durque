package io.durque;

import io.durque.internal.Text;

/** Version zero resolves to the latest locally registered version on first submission only. */
public record Submission(String tenant, String workflow, int version, String key, String input) {
    public Submission {
        Text.identifier(tenant, "tenant");
        Text.identifier(workflow, "workflow");
        Text.identifier(key, "key");
        if (version < 0) {
            throw new IllegalArgumentException("version must be nonnegative");
        }
        Text.validate(input, "input");
    }
}
