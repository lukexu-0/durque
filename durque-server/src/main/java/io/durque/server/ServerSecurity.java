package io.durque.server;

import static org.springframework.http.HttpMethod.GET;
import static org.springframework.http.HttpMethod.POST;
import static org.springframework.http.HttpMethod.PUT;

import jakarta.servlet.DispatcherType;
import java.io.IOException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.AuthenticationManager;
import org.springframework.security.authentication.ProviderManager;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.server.resource.InvalidBearerTokenException;
import org.springframework.security.oauth2.server.resource.authentication.OpaqueTokenAuthenticationProvider;
import org.springframework.security.oauth2.server.resource.web.DefaultBearerTokenResolver;
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.web.authentication.BearerTokenAuthenticationFilter;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.access.intercept.AuthorizationFilter;
import org.springframework.security.web.authentication.preauth.PreAuthenticatedAuthenticationToken;

@Configuration(proxyBeanMethods = false)
@EnableWebSecurity
final class ServerSecurity {
    @Bean
    AuthenticationManager accessTokens(@Value("${durque.access-file:}") String location)
            throws IOException {
        var provider = new OpaqueTokenAuthenticationProvider(new AccessGrants(location));
        // Do not retain the opaque bearer in the authenticated security context.
        provider.setAuthenticationConverter((token, principal) ->
                new PreAuthenticatedAuthenticationToken(
                        principal, null, principal.getAuthorities()));
        return new ProviderManager(provider);
    }

    private static BearerTokenAuthenticationConverter headerOnly() {
        var resolver = new DefaultBearerTokenResolver();
        var converter = new BearerTokenAuthenticationConverter();
        converter.setBearerTokenResolver(request -> {
            var headers = request.getHeaders(HttpHeaders.AUTHORIZATION);
            if (!headers.hasMoreElements()) {
                return null;
            }
            headers.nextElement();
            if (headers.hasMoreElements()) {
                throw new InvalidBearerTokenException("Ambiguous authorization");
            }
            return resolver.resolve(request);
        });
        return converter;
    }
}
