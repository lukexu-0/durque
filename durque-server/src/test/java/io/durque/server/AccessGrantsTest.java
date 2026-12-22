package io.durque.server;

import static java.nio.file.StandardOpenOption.APPEND;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.nio.charset.CharacterCodingException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.oauth2.server.resource.introspection.BadOpaqueTokenException;

class AccessGrantsTest {
    private static final String OLD = "a".repeat(64);
    private static final String NEW = "b".repeat(64);
    private static final String OLD_DIGEST =
            "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb";
    private static final String NEW_DIGEST =
            "a0fab1377f49a759b57f63318262ebe89fabfc990e8e93ceac2984561482b9d4";

    @TempDir Path directory;

    @Test
    void rotationAllowsOverlapAndRevokesTheRemovedKeyOnRestart() throws IOException {
        String tenant = "Shop-東京";
        String grant = " TENANT " + tenant;
        var overlap = load(OLD_DIGEST + grant + "\r\n" + NEW_DIGEST + grant + "\n");
        for (String token : List.of(OLD, NEW)) {
            var principal = overlap.introspect(token);
            assertThat(principal.getName()).isEqualTo(tenant);
            assertThat(principal.getAuthorities())
                    .extracting(GrantedAuthority::getAuthority)
                    .containsExactly("ROLE_TENANT");
            assertThat(principal.toString()).doesNotContain(token, OLD_DIGEST, NEW_DIGEST);
        }
        var rotated = load(NEW_DIGEST + grant);
        assertThat(rotated.introspect(NEW).getName()).isEqualTo(tenant);
        for (String revoked : List.of(OLD, NEW_DIGEST, OLD_DIGEST)) {
            assertThatThrownBy(() -> rotated.introspect(revoked))
                    .isInstanceOf(BadOpaqueTokenException.class)
                    .hasMessageNotContaining(revoked);
        }
    }

    @Test
    void evenARegisteredDigestCannotAuthorizeNonCanonicalTokenText() throws IOException {
        // SHA-256 of 64 capital As, not of their decoded hex bytes.
        var grants = load("d53eda7a637c99cc7fb566d96e9fa109bf15c478410a3f5eb4d4c4e26cd081f6 ADMIN");
        assertThatThrownBy(() -> grants.introspect("A".repeat(64)))
                .isInstanceOf(BadOpaqueTokenException.class);
    }

    @Test
    void oneBadGrantRejectsTheWholeFileWithoutQuotingTheLine() {
        for (String bad :
                List.of(
                        "",
                        "# comment",
                        OLD_DIGEST + " ADMIN",
                        OLD_DIGEST + " TENANT other",
                        NEW_DIGEST.substring(1) + " ADMIN",
                        NEW_DIGEST + "0 ADMIN",
                        "G" + NEW_DIGEST.substring(1) + " ADMIN",
                        "A" + NEW_DIGEST.substring(1) + " MONITOR",
                        NEW_DIGEST + " ROOT",
                        NEW_DIGEST + " tenant shop",
                        NEW_DIGEST + " TENANT",
                        NEW_DIGEST + " TENANT ",
                        NEW_DIGEST + " TENANT a b",
                        NEW_DIGEST + " TENANT a\u0000b",
                        NEW_DIGEST + " TENANT " + "x".repeat(129),
                        NEW_DIGEST + " ADMIN shop",
                        NEW_DIGEST + " MONITOR shop",
                        NEW_DIGEST + "\tADMIN",
                        NEW_DIGEST + "  MONITOR",
                        NEW_DIGEST + " ADMIN ")) {
            assertThatThrownBy(() -> load(OLD_DIGEST + " ADMIN\n" + bad + "\n"))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageNotContaining(OLD_DIGEST)
                    .hasMessageNotContaining(NEW_DIGEST);
        }
    }

    @Test
    void requiresANonemptyRegularFileOfBoundedSize() throws IOException {
        for (String path :
                List.of("", " ", directory.toString(), directory.resolve("missing").toString())) {
            assertThatThrownBy(() -> new AccessGrants(path))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> load("")).isInstanceOf(IllegalArgumentException.class);
        Path file = Files.write(directory.resolve("large"), new byte[1_048_577]);
        assertThatThrownBy(() -> new AccessGrants(file.toString()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("1 MiB");
    }

    @Test
    void malformedUtf8CannotSilentlyChangeTheTenant() throws IOException {
        Path file = Files.writeString(directory.resolve("bad"), OLD_DIGEST + " TENANT shop");
        Files.write(file, new byte[] {(byte) 0xc3}, APPEND);
        assertThatThrownBy(() -> new AccessGrants(file.toString()))
                .isInstanceOf(CharacterCodingException.class);
    }

    private AccessGrants load(String text) throws IOException {
        return new AccessGrants(Files.writeString(directory.resolve("access"), text).toString());
    }
}
