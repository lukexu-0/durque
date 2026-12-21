package io.durque.server;

import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.converter.json.ProblemDetailJacksonMixin;
import tools.jackson.core.StreamWriteFeature;
import tools.jackson.databind.ObjectWriter;
import tools.jackson.databind.json.JsonMapper;

/** Filters run outside MVC advice. Never echo the request or an authentication failure. */
final class FilterProblems {
    private static final ObjectWriter WRITER =
            JsonMapper.builder()
                    .addMixIn(ProblemDetail.class, ProblemDetailJacksonMixin.class)
                    .disable(StreamWriteFeature.AUTO_CLOSE_TARGET)
                    .build()
                    .writerFor(ProblemDetail.class);

    private FilterProblems() {}

    static void write(HttpServletResponse response, HttpStatus status) throws IOException {
        response.setStatus(status.value());
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        WRITER.writeValue(response.getOutputStream(), ProblemDetail.forStatus(status));
    }
}
