package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.durque.HistoryEntry;
import io.durque.LocalChain;
import io.durque.LocalChain.Stage;
import io.durque.RunStatus;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.Lease;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class LocalChainIT extends PostgresIT {
    private Durque engine(String name, List<Stage> stages) {
        var step = Step.named("chain", LocalChain.of(stages)).retry(2, Duration.ZERO);
        var workflow = Workflow.builder(name, 1).revision("rules-1").step(step).build();
        return new Durque(dataSource, List.of(workflow));
    }

    private static Lease claim(Durque engine) {
        return engine.claim("worker", Duration.ofMinutes(1)).orElseThrow();
    }

    private static void finish(Durque engine, UUID id, String expected) throws Exception {
        var lease = claim(engine);
        assertThat(lease.runId()).isEqualTo(id);
        assertThat(engine.complete(lease, engine.invoke(lease))).isTrue();
        var run = engine.find(id).orElseThrow();
        assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(run.steps().get("chain").output()).isEqualTo(expected);
    }

    @Test
    void retryAndHistoricalForkResumeAtDifferentStagesDespiteEqualOutputs() throws Exception {
        var trimmed = new ArrayList<String>();
        Stage trim =
                value -> {
                    trimmed.add(value);
                    return value.strip();
                };
        var failure = new IOException("interrupted calculation");
        var finished = new ArrayList<String>();
        Stage last =
                value -> {
                    finished.add(value);
                    if (finished.size() == 1) {
                        throw failure;
                    }
                    return value + "!";
                };
        var stages = new ArrayList<>(List.of(trim, trim, last));
        var engine = engine("trim", stages);
        stages.clear();
        String output = "local-chain:v1:3:1:\n'\\𝄞::".repeat(200);
        String input = "  " + output + "\t";
        var request = new Submission("text", "trim", 1, "original", input);
        var id = engine.submit(request);
        var first = claim(engine);
        assertThatThrownBy(() -> engine.invoke(first)).isSameAs(failure);
        assertThat(engine.fail(first, failure)).isTrue();

        var reopened = engine("trim", List.of(trim, trim, last));
        assertThat(reopened.submit(request)).isEqualTo(id);
        finish(reopened, id, output + "!");
        assertThat(trimmed).containsExactly(input, output);
        var history = reopened.history(id);
        assertThat(history)
                .extracting(HistoryEntry::event)
                .containsExactly(
                        "SUBMITTED",
                        "CLAIMED",
                        "CHECKPOINT",
                        "CHECKPOINT",
                        "FAILED",
                        "CLAIMED",
                        "SUCCEEDED");
        long cut = history.get(2).revision();
        assertThat(reopened.at(id, cut).steps().get("chain").checkpoint())
                .isEqualTo("local-chain:v1:3:1:" + output);
        assertThat(reopened.at(id, history.get(3).revision()).steps().get("chain").checkpoint())
                .isEqualTo("local-chain:v1:3:2:" + output);

        var fork = reopened.fork(id, cut, "branch");
        finish(reopened, fork, output + "!");
        assertThat(trimmed).containsExactly(input, output, output);
        assertThat(finished).containsExactly(output, output, output);
        assertThat(reopened.history(fork))
                .extracting(HistoryEntry::event)
                .containsExactly("FORKED", "CLAIMED", "CHECKPOINT", "SUCCEEDED");
    }

    @Test
    void expiredFinalResultIsRecomputedFromAnEmptyCheckpointPayload() throws Exception {
        var inputs = new ArrayList<String>();
        Stage shorten =
                value -> {
                    inputs.add(value);
                    return value.isEmpty() ? "done" : value.substring(1);
                };
        var engine = engine("shorten", List.of(shorten, shorten, shorten));
        var id = engine.submit(new Submission("text", "shorten", 1, "expiry", "ab"));
        var lost = claim(engine);
        var stale = engine.invoke(lost);
        jdbc.update(
                "UPDATE durque.attempts SET expires_at = started_at WHERE fence = ?", lost.fence());
        assertThat(engine.complete(lost, stale)).isFalse();
        assertThat(engine.reconcile(1)).isOne();
        finish(engine, id, "done");
        assertThat(inputs).containsExactly("ab", "b", "", "");
    }

    @Test
    void rejectsForeignOrMalformedCheckpointsBeforeExecutingAnyStage() {
        Stage unexpected =
                _ -> {
                    throw new AssertionError("stage ran with invalid progress");
                };
        var engine = engine("invalid", List.of(unexpected, unexpected));
        engine.submit(new Submission("text", "invalid", 1, "invalid", "input"));
        var lease = claim(engine);
        for (String token :
                List.of(
                        "manual",
                        "local-chain:v2:2:1:x",
                        "local-chain:v1:3:1:x",
                        "local-chain:v1:2:0:x",
                        "local-chain:v1:2:2:x",
                        "local-chain:v1:2:01:x",
                        "local-chain:v1:2:1")) {
            engine.checkpoint(lease, token, SqlEffect.NONE);
            assertThatThrownBy(() -> engine.invoke(lease))
                    .as(token)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
