package io.durque.server;

import io.durque.BucketPolicy;
import io.durque.HistoryEntry;
import io.durque.RunView;
import io.durque.Submission;
import io.durque.TenantPolicy;
import io.durque.postgres.Durque;
import io.durque.spring.DurqueClient;
import java.net.URI;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1")
@ConditionalOnBooleanProperty(name = "durque.api.enabled", matchIfMissing = true)
final class DurqueController {
    private final Durque engine;
    private final DurqueClient client;

    DurqueController(Durque engine, DurqueClient client) {
        this.engine = engine;
        this.client = client;
    }

    @PostMapping("/runs")
    ResponseEntity<AcceptedRun> submit(@RequestBody Submission submission) {
        return accepted(client.submit(submission));
    }

    @GetMapping("/runs/{id}")
    RunView find(@PathVariable UUID id) {
        return engine.find(id).orElseThrow(() -> new NoSuchElementException("Run not found"));
    }

    @GetMapping("/runs/{id}/history")
    List<HistoryEntry> history(@PathVariable UUID id) {
        return engine.history(id);
    }

    @GetMapping("/runs/{id}/revisions/{revision}")
    RunView at(@PathVariable UUID id, @PathVariable long revision) {
        return engine.at(id, positiveRevision(revision));
    }

    @PostMapping("/runs/{id}/forks")
    ResponseEntity<AcceptedRun> fork(@PathVariable UUID id, @RequestBody ForkRequest request) {
        return accepted(engine.fork(id, positiveRevision(request.revision()), request.key()));
    }

    @PutMapping("/tenants/{name}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void tenant(@PathVariable String name, @RequestBody TenantPolicy policy) {
        engine.configureTenant(name, policy);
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

    record ForkRequest(long revision, String key) {}
}
