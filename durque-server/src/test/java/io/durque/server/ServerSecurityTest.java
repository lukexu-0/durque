package io.durque.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.http.HttpHeaders.AUTHORIZATION;
import static org.springframework.http.HttpMethod.GET;
import static org.springframework.http.HttpMethod.HEAD;
import static org.springframework.http.HttpMethod.POST;
import static org.springframework.http.HttpMethod.PUT;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.request;

import jakarta.servlet.Filter;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.Cookie;
import jakarta.servlet.http.HttpServletRequest;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockServletContext;
import org.springframework.security.core.Authentication;
import org.springframework.test.context.support.TestPropertySourceUtils;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.support.AnnotationConfigWebApplicationContext;
import tools.jackson.databind.json.JsonMapper;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ServerSecurityTest {
    private static final String RUNS = "/api/v1/runs";
    private static final String RUN = RUNS + "/49b61b83-f47b-4dac-b85c-998d1dddb613";
    private static final String SUBJECT = "authorizedSubject";
    private static final String TOKEN = "a".repeat(64);
    private static final String ADMIN_KEY = "b".repeat(64);
    private static final String MONITOR_KEY = "c".repeat(64);
    private static final String COLLIDING_NAME_KEY = "d".repeat(64);
    private final AnnotationConfigWebApplicationContext context =
            new AnnotationConfigWebApplicationContext();
    private MockMvc http;

    @BeforeAll
    void workerWithoutApiControllers(@TempDir Path directory) throws IOException {
        Path grants =
                Files.writeString(
                        directory.resolve("access"),
                        """
                        ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb TENANT Shop-東京
                        a0fab1377f49a759b57f63318262ebe89fabfc990e8e93ceac2984561482b9d4 ADMIN
                        52b6419d27bd7f547cee3b92f8c17a908b8a49601ecbec161e5030de1dfe9e0a MONITOR
                        d91323a5298f3b9f814db29efaa271f24fbdccedfdd062491b8abc8e07b7fb69 TENANT ADMIN
                        """);
        context.setServletContext(new MockServletContext());
        TestPropertySourceUtils.addInlinedPropertiesToEnvironment(
                context, "durque.access-file=" + grants);
        context.register(ServerSecurity.class);
        context.refresh();
        Filter security = context.getBean("springSecurityFilterChain", Filter.class);
        Filter observe =
                (request, response, chain) -> {
                    var user = (Authentication) ((HttpServletRequest) request).getUserPrincipal();
                    if (user != null) {
                        assertThat(user.getCredentials()).isNull();
                        assertThat(user.toString())
                                .doesNotContain(TOKEN, ADMIN_KEY, MONITOR_KEY, COLLIDING_NAME_KEY);
                    }
                    request.setAttribute(SUBJECT, user == null ? "anonymous" : user.getName());
                    chain.doFilter(request, response);
                };
        http = MockMvcBuilders.webAppContextSetup(context).addFilters(security, observe).build();
    }

    @AfterAll
    void close() {
        context.close();
    }

    @Test
    void eachMethodAndPathHasAnExplicitRoleEvenOnAWorker() throws Exception {
        record Endpoint(HttpMethod method, String path, String role) {}
        record Caller(String role, String name, String token) {}
        var callers =
                List.of(
                        new Caller("public", "anonymous", null),
                        new Caller("TENANT", "Shop-東京", TOKEN),
                        new Caller("TENANT", "ADMIN", COLLIDING_NAME_KEY),
                        new Caller("ADMIN", "ADMIN", ADMIN_KEY),
                        new Caller("MONITOR", "MONITOR", MONITOR_KEY));
        for (var route :
                List.of(
                        new Endpoint(GET, "/actuator/health", "public"),
                        new Endpoint(GET, "/actuator/prometheus", "MONITOR"),
                        new Endpoint(POST, RUNS, "TENANT"),
                        new Endpoint(GET, RUN, "TENANT"),
                        new Endpoint(GET, RUN + "/history", "TENANT"),
                        new Endpoint(GET, RUN + "/revisions/1", "TENANT"),
                        new Endpoint(POST, RUN + "/forks", "TENANT"),
                        new Endpoint(PUT, "/api/v1/tenants/shop", "ADMIN"),
                        new Endpoint(PUT, "/api/v1/tenants/shop/admission", "ADMIN"),
                        new Endpoint(PUT, "/api/v1/buckets/mail", "ADMIN"),
                        new Endpoint(GET, RUNS, null),
                        new Endpoint(POST, RUN + "/history", null),
                        new Endpoint(GET, "/api/v1/tenants/shop", null),
                        new Endpoint(HEAD, "/actuator/health", null),
                        new Endpoint(GET, "/actuator/health/db", null),
                        new Endpoint(GET, "/.well-known/oauth-protected-resource", null),
                        new Endpoint(GET, "/error", null),
                        new Endpoint(POST, "/logout", null))) {
            for (var caller : callers) {
                var call = request(route.method(), route.path());
                if (caller.token() != null) {
                    call.header(AUTHORIZATION, "Bearer " + caller.token());
                }
                var result = http.perform(call).andReturn();
                assertThat(result.getRequest().getSession(false)).isNull();
                assertThat(result.getResponse().getHeader(HttpHeaders.CACHE_CONTROL))
                        .contains("no-store");
                if ("public".equals(route.role()) || caller.role().equals(route.role())) {
                    assertThat(result.getRequest().getAttribute(SUBJECT))
                            .as("%s", route)
                            .isEqualTo(caller.name());
                    if (route.path().startsWith("/api/")) {
                        assertThat(result.getResponse().getStatus()).isEqualTo(404);
                    }
                } else {
                    denied(result, caller.token() == null ? 401 : 403);
                }
            }
        }
    }

    @Test
    void acceptsOnlyOneAuthorizationHeaderAndNoAmbientCredentials() throws Exception {
        String bearer = "Bearer " + TOKEN;
        for (String bad :
                List.of(
                        "Basic " + TOKEN,
                        "Bearer",
                        bearer + "0",
                        bearer + ", " + bearer,
                        "Bearer " + "f".repeat(64),
                        "Bearer  " + TOKEN,
                        "Bearer abc?")) {
            denied(http.perform(get(RUN).header(AUTHORIZATION, bad)).andReturn(), 401);
        }
        denied(http.perform(get(RUN).header(AUTHORIZATION, bearer, bearer)).andReturn(), 401);
        denied(http.perform(get(RUN).queryParam("access_token", TOKEN)).andReturn(), 401);
        denied(http.perform(get(RUN).cookie(new Cookie("access_token", TOKEN))).andReturn(), 401);
        denied(
                http.perform(
                                post(RUNS)
                                        .contentType(MediaType.APPLICATION_FORM_URLENCODED)
                                        .param("access_token", TOKEN))
                        .andReturn(),
                401);
    }

    @Test
    void unauthorizedAndForbiddenRequestsNeverReadTheBody() throws Exception {
        for (String header : List.of("", "Bearer " + ADMIN_KEY)) {
            var request =
                    new MockHttpServletRequest("POST", RUNS) {
                        @Override
                        public ServletInputStream getInputStream() {
                            throw new AssertionError("Read before authorization");
                        }
                    };
            request.addHeader(HttpHeaders.TRANSFER_ENCODING, "chunked");
            if (!header.isEmpty()) {
                request.addHeader(AUTHORIZATION, header);
            }
            var result = http.perform(context -> request).andReturn();
            denied(result, header.isEmpty() ? 401 : 403);
        }
    }

    private static void denied(MvcResult result, int status) throws IOException {
        MockHttpServletResponse response = result.getResponse();
        assertThat(result.getRequest().getAttribute(SUBJECT)).isNull();
        assertThat(response.getStatus())
                .as("%s %s", result.getRequest().getMethod(), result.getRequest().getRequestURI())
                .isEqualTo(status);
        assertThat(response.getContentType()).startsWith(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        if (!HEAD.matches(result.getRequest().getMethod())) {
            assertThat(response.getContentAsString())
                    .doesNotContain(TOKEN, ADMIN_KEY, MONITOR_KEY, COLLIDING_NAME_KEY);
            assertThat(
                            JsonMapper.shared()
                                    .readTree(response.getContentAsByteArray())
                                    .path("status")
                                    .intValue())
                    .isEqualTo(status);
        }
        if (status == 401) {
            assertThat(response.getHeader(HttpHeaders.WWW_AUTHENTICATE)).isEqualTo("Bearer");
        }
    }
}
