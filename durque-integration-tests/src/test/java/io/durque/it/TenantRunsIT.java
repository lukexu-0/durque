package io.durque.it;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

import io.durque.HistoryEntry;
import io.durque.IdempotencyConflictException;
import io.durque.SqlEffect;
import io.durque.Step;
import io.durque.StepResult;
import io.durque.Submission;
import io.durque.Workflow;
import io.durque.postgres.Durque;
import io.durque.postgres.TenantRuns;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TenantRunsIT extends PostgresIT {
    private static final UUID MISSING = new UUID(0, 0);
    private Durque engine;

    @BeforeAll
    void open() {
        var step = Step.named("echo", ctx -> StepResult.complete(ctx.input()));
        engine = new Durque(dataSource, List.of(Workflow.builder("copy", 1).step(step).build()));
    }

    @BeforeEach
    void reset() {
        jdbc.execute("TRUNCATE durque.tenants, durque.definitions CASCADE");
    }

    private UUID submit(String tenant) {
        return engine.submit(new Submission(tenant, "copy", 1, "shared", "private:" + tenant));
    }

    @Test
    void onlyTheExactOwnerCanReadEachRunAndItsRevisions() {
        var runs = new LinkedHashMap<String, UUID>();
        for (var tenant :
                List.of(
                        "shop",
                        "Shop",
                        "shop ",
                        "sh%",
                        "sh_p",
                        "shöp",
                        "sho\u0308p",
                        "shop' OR TRUE --")) {
            runs.put(tenant, submit(tenant));
        }
        for (var owner : runs.entrySet()) {
            var scope = engine.tenant(owner.getKey());
            var id = owner.getValue();
            var original = scope.find(id).orElseThrow();
            assertThat(original.input()).isEqualTo("private:" + owner.getKey());
            assertThat(scope.at(id, 1)).isEqualTo(original);
            assertThat(scope.history(id, 0, 1).entries()).isEqualTo(engine.history(id));
            var child = scope.fork(id, 1, "branch");
            assertThat(scope.fork(id, 1, "branch")).isEqualTo(child);
            var fork = scope.find(child).orElseThrow();
            assertThat(fork.parentId()).isEqualTo(id);
            assertThat(fork.input()).isEqualTo(original.input());
            var missing = catchThrowable(() -> scope.at(MISSING, 1));
            assertThat(missing).isExactlyInstanceOf(NoSuchElementException.class);
            unknown(() -> scope.at(id, 2), missing);
            unknown(() -> scope.fork(id, 2, "branch"), missing);
            hidden(scope, MISSING, missing);
            for (var other : runs.values()) {
                if (!id.equals(other)) {
                    hidden(scope, other, missing);
                }
            }
        }
    }

    private static void hidden(TenantRuns scope, UUID id, Throwable missing) {
        assertThat(scope.find(id)).isEmpty();
        unknown(() -> scope.at(id, 1), missing);
        unknown(() -> scope.history(id, 0, 1), missing);
        unknown(() -> scope.history(id, 1, 1), missing);
        // An existing request key must not reveal either a replay or a conflict.
        unknown(() -> scope.fork(id, 1, "branch"), missing);
    }

    private static void unknown(Runnable request, Throwable missing) {
        assertThatThrownBy(request::run)
                .isExactlyInstanceOf(NoSuchElementException.class)
                .hasMessage(missing.getMessage());
    }

    @Test
    void invalidIdentitiesCannotTurnIntoGlobalOrReplacementCharacterLookups() {
        assertThatThrownBy(() -> engine.tenant(null)).isInstanceOf(IllegalArgumentException.class);
        for (var invalid : List.of("", " ", "\0", "\ud800", "a".repeat(129))) {
            assertThatThrownBy(() -> engine.tenant(invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void forkUsesTheAuthorizedRevisionRatherThanTheLiveState() {
        var id = submit("shop");
        var scope = engine.tenant("shop");
        var lease = engine.claim("worker", Duration.ofMinutes(1)).orElseThrow();
        engine.checkpoint(lease, "saved", SqlEffect.NONE);
        var saved = scope.find(id).orElseThrow();
        engine.checkpoint(lease, "later", SqlEffect.NONE);
        assertThat(engine.complete(lease, StepResult.complete("done"))).isTrue();

        var branch = scope.fork(id, saved.revision(), "copy");
        var child = scope.find(branch).orElseThrow();
        assertThat(child.parentRevision()).isEqualTo(saved.revision());
        assertThat(child.steps().get("echo").checkpoint()).isEqualTo("saved");
        assertThat(scope.at(id, saved.revision())).isEqualTo(saved);
        assertThat(scope.fork(id, saved.revision(), "copy")).isEqualTo(branch);
        assertThatThrownBy(() -> scope.fork(id, 1, "copy"))
                .isInstanceOf(IdempotencyConflictException.class);
        assertThat(engine.tenant("other").find(branch)).isEmpty();
    }

    @Test
    void appendsDoNotShiftTheCursorOrChangeAnEarlierPage() {
        var id = submit("shop");
        var scope = engine.tenant("shop");
        var lease = engine.claim("worker", Duration.ofMinutes(1)).orElseThrow();
        engine.checkpoint(lease, "one", SqlEffect.NONE);
        var prefix = scope.history(id, 0, 2);
        assertThat(prefix.nextAfter()).isEqualTo(2L);
        engine.checkpoint(lease, "two", SqlEffect.NONE);
        assertThat(engine.complete(lease, StepResult.complete("done"))).isTrue();
        var tail = scope.history(id, prefix.nextAfter(), 3);
        assertThat(prefix.entries()).extracting(HistoryEntry::revision).containsExactly(1L, 2L);
        assertThat(tail.entries()).extracting(HistoryEntry::revision).containsExactly(3L, 4L, 5L);
        assertThat(tail.nextAfter()).isNull();
        assertThatThrownBy(() -> prefix.entries().clear())
                .isInstanceOf(UnsupportedOperationException.class);

        var all = engine.history(id);
        for (int after = 0; after <= all.size(); after++) {
            for (int limit : List.of(1, 2, 3, 5, 500)) {
                var page = scope.history(id, after, limit);
                int end = Math.min(after + limit, all.size());
                assertThat(page.entries()).isEqualTo(all.subList(after, end));
                if (end == all.size()) {
                    assertThat(page.nextAfter()).isNull();
                } else {
                    assertThat(page.nextAfter()).isEqualTo((long) end);
                }
            }
        }
    }

    @Test
    void pageBoundsDoNotWrapOrTurnAnExhaustedRunIntoAMissingOne() {
        var id = submit("shop");
        var scope = engine.tenant("shop");
        var empty = scope.history(id, Long.MAX_VALUE - 1, 500);
        assertThat(empty.entries()).isEmpty();
        assertThat(empty.nextAfter()).isNull();
        for (var after : List.of(-1L, Long.MIN_VALUE, Long.MAX_VALUE)) {
            assertThatThrownBy(() -> scope.history(id, after, 1))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        for (var limit : List.of(-1, 0, 501, Integer.MAX_VALUE)) {
            assertThatThrownBy(() -> scope.history(id, 0, limit))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
