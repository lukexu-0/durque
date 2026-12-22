package io.durque.server;

import static org.assertj.core.api.Assertions.assertThat;

import io.durque.TenantPolicy;
import jakarta.servlet.ServletInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.mock.web.DelegatingServletInputStream;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import tools.jackson.databind.json.JsonMapper;

class RequestLimitFilterTest {
    private static final int ONE_MIB = 1_048_576;
    private static final String SUBMISSION =
            """
            {"tenant":"shop","workflow":"order","version":1,"key":"42","input":"private-data"}
            """;

    @Test
    void conditionalReadsCannotBypassTheBodyPolicy() throws Exception {
        var request = new MockHttpServletRequest("GET", "/api/v1/runs/abc");
        request.addHeader(HttpHeaders.IF_NONE_MATCH, "*");
        request.setContent(new byte[ONE_MIB + 1]);
        assertProblem(request, 413);
        request.setContent(new byte[1]);
        assertProblem(request, 400);
        request.addHeader(HttpHeaders.CONTENT_ENCODING, "gzip");
        assertProblem(request, 415);
        assertProblem(chunked("GET", "/api/v1/runs/abc", new byte[1]), 400);
    }

    @Test
    void declaredOversizeIsRejectedWithoutOpeningTheBodyOrNarrowingItsLength() throws Exception {
        var request =
                new MockHttpServletRequest("PUT", "/api/v1/buckets/ship") {
                    @Override
                    public long getContentLengthLong() {
                        return 1L << 32;
                    }

                    @Override
                    public ServletInputStream getInputStream() {
                        throw new AssertionError("The length already exceeds the limit");
                    }
                };
        assertProblem(request, 413);
    }

    @ParameterizedTest
    @ValueSource(strings = {SUBMISSION, SUBMISSION + "{}", "{\"input\":\"private-data"})
    void chunkedOverflowPrecedesParsingEvenAfterACompleteRoot(String prefix) throws Exception {
        byte[] start = prefix.getBytes(StandardCharsets.UTF_8);
        byte[] body = Arrays.copyOf(start, ONE_MIB + 1);
        Arrays.fill(body, start.length, body.length, (byte) ' ');
        assertProblem(chunked("POST", "/api/v1/runs", body), 413);
    }

    @Test
    void chunkedPolicyEndingExactlyAtTheLimitReachesTheReaderIntact() throws Exception {
        byte[] policy = "{\"weight\":4,\"maxInFlight\":7}".getBytes(StandardCharsets.UTF_8);
        byte[] body = new byte[ONE_MIB];
        int offset = body.length - policy.length;
        Arrays.fill(body, 0, offset, (byte) ' ');
        System.arraycopy(policy, 0, body, offset, policy.length);
        var request = chunked("PUT", "/api/v1/tenants/shop", body);
        request.addHeader(HttpHeaders.CONTENT_ENCODING, "identity");
        var chain = new MockFilterChain();
        new RequestLimitFilter().doFilter(request, new MockHttpServletResponse(), chain);
        var input = chain.getRequest().getInputStream();
        assertThat(JsonMapper.shared().readValue(input, TenantPolicy.class))
                .isEqualTo(new TenantPolicy(4, 7));
    }

    @Test
    void aSecondEncodingHeaderCannotHideCompression() throws Exception {
        var request = new MockHttpServletRequest("POST", "/api/v1/runs");
        request.addHeader(HttpHeaders.CONTENT_ENCODING, "identity");
        request.addHeader(HttpHeaders.CONTENT_ENCODING, "gzip");
        request.setContent(SUBMISSION.getBytes(StandardCharsets.UTF_8));
        assertProblem(request, 415);
    }

    @Test
    void unreadableChunksAreNotDispatchedAsAnEmptyRequest() throws Exception {
        var stream = new DelegatingServletInputStream(InputStream.nullInputStream());
        stream.close();
        var request =
                new MockHttpServletRequest("POST", "/api/v1/runs") {
                    @Override
                    public ServletInputStream getInputStream() {
                        return stream;
                    }
                };
        assertProblem(request, 400);
    }

    private static MockHttpServletRequest chunked(String method, String uri, byte[] body) {
        var request =
                new MockHttpServletRequest(method, uri) {
                    @Override
                    public int getContentLength() {
                        return -1;
                    }
                };
        request.addHeader(HttpHeaders.TRANSFER_ENCODING, "chunked");
        request.setContent(body);
        return request;
    }

    private static void assertProblem(MockHttpServletRequest request, int status) throws Exception {
        var response = new MockHttpServletResponse();
        var chain = new MockFilterChain();
        new RequestLimitFilter().doFilter(request, response, chain);
        assertThat(chain.getRequest()).isNull();
        assertThat(response.getStatus()).isEqualTo(status);
        assertThat(response.getContentType()).startsWith(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        String body = response.getContentAsString();
        assertThat(body).hasSizeLessThan(512).doesNotContain("private-data");
        assertThat(JsonMapper.shared().readTree(body).path("status").intValue()).isEqualTo(status);
    }
}
