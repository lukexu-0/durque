package io.durque.server;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.nio.charset.StandardCharsets.UTF_8;

import io.durque.internal.Text;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.LineNumberReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.oauth2.core.DefaultOAuth2AuthenticatedPrincipal;
import org.springframework.security.oauth2.core.OAuth2AuthenticatedPrincipal;
import org.springframework.security.oauth2.server.resource.introspection.BadOpaqueTokenException;
import org.springframework.security.oauth2.server.resource.introspection.OpaqueTokenIntrospector;

/** A startup snapshot. Only digests and their grants survive loading. */
final class AccessGrants implements OpaqueTokenIntrospector {
    private static final int MAX_BYTES = 1 << 20;
    private static final Pattern TOKEN = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern GRANT =
            Pattern.compile(
                    "(?<digest>[0-9a-f]{64}) (?:(?<service>ADMIN|MONITOR)|TENANT (?<tenant>\\S{1,128}))",
                    Pattern.UNICODE_CHARACTER_CLASS);

    private final Map<String, OAuth2AuthenticatedPrincipal> principals = new HashMap<>();

    AccessGrants(String location) throws IOException {
        Path path = Path.of(location);
        if (location.isBlank() || !Files.isRegularFile(path)) {
            throw new IllegalArgumentException("durque.access-file must name a regular file");
        }
        try (var input = Files.newInputStream(path)) {
            // Bound the actual read, including a growing file or an unterminated line.
            byte[] bytes = input.readNBytes(MAX_BYTES + 1);
            if (bytes.length > MAX_BYTES) {
                throw new IllegalArgumentException("durque.access-file exceeds 1 MiB");
            }
            var source = new ByteArrayInputStream(bytes);
            try (var reader =
                    new LineNumberReader(new InputStreamReader(source, UTF_8.newDecoder()))) {
                for (String line = reader.readLine(); line != null; line = reader.readLine()) {
                    add(line, reader.getLineNumber());
                }
            }
        }
        if (principals.isEmpty()) {
            throw new IllegalArgumentException("durque.access-file is empty");
        }
    }

    private void add(String line, int number) {
        var grant = GRANT.matcher(line);
        if (!grant.matches()) {
            throw new IllegalArgumentException("Invalid access grant at line " + number);
        }
        String tenant = grant.group("tenant");
        if (tenant != null) {
            Text.identifier(tenant, "tenant");
        }
        String role = tenant == null ? grant.group("service") : "TENANT";
        String name = tenant == null ? role : tenant;
        var principal =
                new DefaultOAuth2AuthenticatedPrincipal(
                        name,
                        Map.of("sub", name),
                        List.of(new SimpleGrantedAuthority("ROLE_" + role)));
        if (principals.putIfAbsent(grant.group("digest"), principal) != null) {
            throw new IllegalArgumentException("Duplicate access grant at line " + number);
        }
    }

    @Override
    public OAuth2AuthenticatedPrincipal introspect(String token) {
        var principal = TOKEN.matcher(token).matches() ? principals.get(digest(token)) : null;
        if (principal == null) {
            throw new BadOpaqueTokenException("Invalid bearer token");
        }
        return principal;
    }

    private static String digest(String token) {
        try {
            var sha256 = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(sha256.digest(token.getBytes(US_ASCII)));
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 is unavailable", failure);
        }
    }
}
