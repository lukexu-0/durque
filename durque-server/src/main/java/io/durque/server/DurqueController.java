package io.durque.server;

import io.durque.BucketPolicy;
import io.durque.HistoryEntry;
import io.durque.RunView;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.postgres.Durque;
import io.durque.spring.DurqueClient;
import java.net.URI;
import java.security.Principal;
import java.util.List;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/v1")
@ConditionalOnBooleanProperty(name = "durque.api.enabled", matchIfMissing = true)
record DurqueController(Durque engine, DurqueClient client) {

    @PostMapping("/runs")
    ResponseEntity<AcceptedRun> submit(Principal identity, @RequestBody Submission submission) {
        if (!identity.getName().equals(submission.tenant())) {
            throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Tenant not authorized");
        }
        return accepted(client.submit(submission));
    }

    @GetMapping("/runs/{id}")
    ResponseEntity<RunView> find(Principal identity, @PathVariable UUID id) {
        var run = engine.tenant(identity.getName()).find(id).orElseThrow();
        return representation(run);
    }

    @GetMapping("/runs/{id}/history")
    ResponseEntity<List<HistoryEntry>> history(
            Principal identity,
            @PathVariable UUID id,
            @RequestParam(defaultValue = "0") long after,
            @RequestParam(defaultValue = "100") int limit) {
        var page = engine.tenant(identity.getName()).history(id, after, limit);
        var response = ResponseEntity.ok().cacheControl(CacheControl.noStore());
        if (page.nextAfter() != null) {
            String next =
                    "/api/v1/runs/" + id + "/history?after=" + page.nextAfter() + "&limit=" + limit;
            response.header(HttpHeaders.LINK, "<" + next + ">; rel=\"next\"");
        }
        return response.body(page.entries());
    }

    @GetMapping("/runs/{id}/revisions/{revision}")
    ResponseEntity<RunView> at(
            Principal identity, @PathVariable UUID id, @PathVariable long revision) {
        return representation(engine.tenant(identity.getName()).at(id, positiveRevision(revision)));
    }

    private static ResponseEntity<RunView> representation(RunView run) {
        // Resolve tenant visibility first. A validator must not leak another tenant's existence.
        return ResponseEntity.ok()
                .cacheControl(CacheControl.noStore())
                .eTag("\"" + run.id() + ":" + run.revision() + "\"")
                .body(run);
    }

    @PostMapping("/runs/{id}/forks")
    ResponseEntity<AcceptedRun> fork(
            Principal identity, @PathVariable UUID id, @RequestBody ForkRequest request) {
        return accepted(
                engine.tenant(identity.getName())
                        .fork(id, positiveRevision(request.revision()), request.key()));
    }

    @PutMapping("/tenants/{name}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void tenant(@PathVariable String name, @RequestBody TenantPolicy policy) {
        engine.configureTenant(name, policy);
    }

    @PutMapping("/tenants/{name}/admission")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void admission(@PathVariable String name, @RequestBody Admission state) {
        engine.pauseTenant(name, state.paused());
    }

    @PutMapping("/buckets/{name}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void bucket(@PathVariable String name, @RequestBody BucketPolicy policy) {
        engine.configureBucket(name, policy);
    }

    private static long positiveRevision(long revision) {
        if (revision < 1) {
            throw new IllegalArgumentException("revision must be positive");
        }
        return revision;
    }

    private static ResponseEntity<AcceptedRun> accepted(UUID id) {
        return ResponseEntity.accepted()
                .location(URI.create("/api/v1/runs/" + id))
                .body(new AcceptedRun(id));
    }

    record AcceptedRun(UUID id) {}

    record Admission(boolean paused) {}

    record ForkRequest(long revision, String key) {}
}
