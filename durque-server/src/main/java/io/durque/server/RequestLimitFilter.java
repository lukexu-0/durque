package io.durque.server;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;
import jakarta.servlet.http.HttpServletResponse;
import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.web.filter.OncePerRequestFilter;

final class RequestLimitFilter extends OncePerRequestFilter {
    private static final int MAX_BYTES = 1 << 20;

    @Override
    protected void doFilterInternal(
            HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws IOException, ServletException {
        long length = request.getContentLengthLong();
        if (length > MAX_BYTES) {
            FilterProblems.write(response, HttpStatus.CONTENT_TOO_LARGE);
            return;
        }
        if (request.getHeader(HttpHeaders.CONTENT_ENCODING) != null) {
            var encodings = request.getHeaders(HttpHeaders.CONTENT_ENCODING);
            while (encodings.hasMoreElements()) {
                if (!"identity".equalsIgnoreCase(encodings.nextElement().trim())) {
                    FilterProblems.write(response, HttpStatus.UNSUPPORTED_MEDIA_TYPE);
                    return;
                }
            }
        }

        if ("GET".equals(request.getMethod())) {
            // Even a conditional read cannot carry a payload. Reject chunked framing
            // without buffering it, and check unknown-length HTTP/2 bodies at most one byte.
            if (length > 0
                    || request.getHeader(HttpHeaders.TRANSFER_ENCODING) != null
                    || (length < 0 && request.getInputStream().read() != -1)) {
                FilterProblems.write(response, HttpStatus.BAD_REQUEST);
            } else {
                chain.doFilter(request, response);
            }
            return;
        }

        // The container frames fixed-length bodies. Leave them on the normal streaming path.
        if (length >= 0 && request.getHeader(HttpHeaders.TRANSFER_ENCODING) == null) {
            chain.doFilter(request, response);
            return;
        }

        // Determine the size before Jackson can reject a prefix or accept a complete first root.
        byte[] body;
        try {
            body = request.getInputStream().readNBytes(MAX_BYTES + 1);
        } catch (IOException invalidBody) {
            FilterProblems.write(response, HttpStatus.BAD_REQUEST);
            return;
        }
        if (body.length > MAX_BYTES) {
            FilterProblems.write(response, HttpStatus.CONTENT_TOO_LARGE);
            return;
        }
        chain.doFilter(new BufferedRequest(request, body), response);
    }

    private static final class BufferedRequest extends HttpServletRequestWrapper {
        private final ServletInputStream input;

        BufferedRequest(HttpServletRequest request, byte[] body) {
            super(request);
            input = new BodyStream(body);
        }

        @Override
        public ServletInputStream getInputStream() {
            return input;
        }

        @Override
        public BufferedReader getReader() throws IOException {
            String encoding = getCharacterEncoding();
            return new BufferedReader(
                    new InputStreamReader(
                            input, encoding == null ? StandardCharsets.UTF_8.name() : encoding));
        }
    }

    private static final class BodyStream extends ServletInputStream {
        private final ByteArrayInputStream input;

        BodyStream(byte[] body) {
            input = new ByteArrayInputStream(body);
        }

        @Override
        public int read() {
            return input.read();
        }

        @Override
        public int read(byte[] bytes, int offset, int length) {
            return input.read(bytes, offset, length);
        }

        @Override
        public boolean isFinished() {
            return input.available() == 0;
        }

        @Override
        public boolean isReady() {
            return true;
        }

        @Override
        public void setReadListener(ReadListener listener) {
            throw new IllegalStateException("Request bodies are read synchronously");
        }
    }
}
