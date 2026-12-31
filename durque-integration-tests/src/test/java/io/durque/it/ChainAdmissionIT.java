package io.durque.it;

import static io.durque.StepResult.complete;
import static io.durque.WorkerConfig.defaults;
import static io.durque.it.WorkerIT.expect;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;
import static org.awaitility.Awaitility.await;

import io.durque.Action;
import io.durque.HistoryEntry;
import io.durque.RunStatus;
import io.durque.Step;
import io.durque.StepStatus;
import io.durque.StepView;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.Workflow;
import io.durque.it.WorkerIT.Gate;
import io.durque.postgres.Durque;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

@Execution(ExecutionMode.SAME_THREAD)
class ChainAdmissionIT extends PostgresIT {
    private Durque engine;

    private Gate prepare(int participants) {
        var gate = new Gate(participants);
        Action read = ctx -> complete(ctx.input() + ":" + gate.run(ctx).output());
        Action parse = ctx -> complete(ctx.outputs().get("read") + ":parse");
        Action post = ctx -> complete(ctx.outputs().get("parse") + ":post");
        var flow = Workflow.builder("chain", 1).step(Step.named("read", read));
        flow.step(Step.named("parse", parse).after("read"));
        flow.step(Step.named("post", post).after("parse"));
        engine = new Durque(dataSource, List.of(flow.build()));
        jdbc.execute("TRUNCATE durque.tenants, durque.definitions CASCADE");
        return gate;
    }

    private UUID submit(String tenant, String key) {
        return engine.submit(new Submission(tenant, "chain", 1, key, key));
    }

    @Test
    void concurrentChainsRetainTheirOwnOutputsAndOrderedTransitions() throws Exception {
        var gate = prepare(4);
        var ids = new UUID[16];
        for (int i = 0; i < ids.length; i++) {
            ids[i] = submit("tenant" + i % 8, "item" + i);
        }
        try (var _ = engine.start(defaults("left"));
                var _ = engine.start(defaults("right"))) {
            try (gate) {
                expect(gate.entered);
            }
            for (int i = 0; i < ids.length; i++) {
                succeeded(ids[i], "item" + i);
            }
        }
    }

    @Test
    void pauseDuringReadLeavesTheSavedResultForAReplacementWorker() throws Exception {
        var gate = prepare(1);
        var id = submit("held", "original");
        try (var _ = engine.start(defaults("left"));
                var _ = engine.start(defaults("right"))) {
            try (gate) {
                expect(gate.entered);
                engine.pauseTenant("held", true);
            }
            await().atMost(10, SECONDS).until(() -> engine.find(id).orElseThrow().revision() >= 3);
            succeeded(submit("other", "free"), "free");
        }
        var paused = engine.find(id).orElseThrow();
        assertThat(paused.revision()).isEqualTo(3);
        assertThat(paused.steps().get("read").output()).isEqualTo("original:read");
        assertThat(paused.steps().get("parse").status()).isEqualTo(StepStatus.READY);
        assertThat(paused.steps().get("post").status()).isEqualTo(StepStatus.WAITING);
        try (var _ = engine.start(defaults("replacement"))) {
            engine.pauseTenant("held", false);
            succeeded(id, "original");
        }
    }

    @Test
    void aLiveLeaseBlocksBothArrivalsButNotAnotherTenant() throws Exception {
        prepare(0).close();
        engine.configureTenant("limited", new TenantPolicy(1, 1));
        var held = submit("limited", "held");
        var lease = engine.claim("owner", Duration.ofMinutes(1)).orElseThrow();
        var first = submit("limited", "first");
        var second = submit("limited", "second");
        var free = submit("other", "free");
        try (var _ = engine.start(defaults("left"));
                var _ = engine.start(defaults("right"))) {
            succeeded(free, "free");
            for (var id : List.of(first, second)) {
                assertThat(engine.find(id).orElseThrow().revision()).isOne();
            }
            assertThat(engine.complete(lease, engine.invoke(lease))).isTrue();
            succeeded(held, "held");
            succeeded(first, "first");
            succeeded(second, "second");
        }
    }

    private void succeeded(UUID id, String input) {
        var run =
                await().atMost(10, SECONDS)
                        .pollDelay(Duration.ZERO)
                        .until(() -> engine.find(id).orElseThrow(), r -> r.status().terminal());
        assertThat(run.status()).isEqualTo(RunStatus.SUCCEEDED);
        assertThat(run.steps().values())
                .extracting(StepView::name, StepView::attempt, StepView::output)
                .containsExactlyInAnyOrder(
                        tuple("read", 1, input + ":read"),
                        tuple("parse", 1, input + ":read:parse"),
                        tuple("post", 1, input + ":read:parse:post"));
        assertThat(engine.history(id))
                .extracting(HistoryEntry::event, HistoryEntry::step)
                .containsExactly(
                        tuple("SUBMITTED", null),
                        tuple("CLAIMED", "read"),
                        tuple("SUCCEEDED", "read"),
                        tuple("CLAIMED", "parse"),
                        tuple("SUCCEEDED", "parse"),
                        tuple("CLAIMED", "post"),
                        tuple("SUCCEEDED", "post"));
        assertThat(engine.at(id, 7)).isEqualTo(run);
    }
}
