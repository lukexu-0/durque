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
}
