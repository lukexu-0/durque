package io.durque;

import io.durque.internal.Text;
import java.util.List;

/**
 * Sequential, side-effect-free transformations in one durable step. Each attempt runs locally under
 * one lease, outside SQL. The whole step shares one retry budget and one {@link
 * StepContext#idempotencyKey() idempotency key} across attempts, not one per stage. A fork gets a
 * new key.
 *
 * <p>Do not enable speculation or mix manual checkpoints with a chain. Stage code and order are not
 * part of the workflow fingerprint. Set {@link Workflow.Builder#revision(String)} and publish a new
 * workflow version when changing the chain.
 */
public final class LocalChain implements Action {
    private final List<Stage> stages;
    private final String prefix;

    private LocalChain(List<Stage> stages) {
        this.stages = stages;
        prefix = "local-chain:v1:" + stages.size() + ":";
    }

    int size() {
        return stages.size();
    }

    /** A repeatable computation. A stage can run again if its result did not commit. */
    @FunctionalInterface
    public interface Stage {
        String run(String input) throws Exception;
    }

    /**
     * Snapshot a nonempty list of stages for {@link Step#named(String, Action)}. The first stage
     * receives the run input. Each nonfinal result is checkpointed in full before the next stage
     * starts. Retries and forks resume after the last saved stage. The final result commits as the
     * step output, not as another checkpoint.
     */
    public static Action of(List<Stage> stages) {
        var chain = List.copyOf(stages);
        if (chain.isEmpty()) {
            throw new IllegalArgumentException("A local chain requires at least one stage");
        }
        return new LocalChain(chain);
    }

    @Override
    public StepResult run(StepContext ctx) throws Exception {
        int next = 0;
        String value = ctx.input();
        String token = ctx.checkpoint();
        if (token != null) {
            // Only the header is delimited. Everything after the ordinal is the verbatim output.
            int end = token.indexOf(':', prefix.length());
            if (!token.startsWith(prefix) || end <= prefix.length()) {
                throw new IllegalArgumentException("Invalid local chain checkpoint");
            }
            next = Integer.parseInt(token, prefix.length(), end, 10);
            if (next < 1
                    || next >= stages.size()
                    || !token.startsWith(next + ":", prefix.length())) {
                throw new IllegalArgumentException("Invalid local chain checkpoint ordinal");
            }
            value = token.substring(end + 1);
        }
        Text.validate(value, "stage input");
        while (next < stages.size() - 1) {
            value = stages.get(next).run(value);
            Text.validate(value, "stage output");
            next++;
            ctx.save(prefix + next + ":" + value);
        }
        return StepResult.complete(stages.getLast().run(value));
    }
}
