package io.durque.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.durque.Submission;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

class SubmissionJsonTest {
    private static final JsonMapper MAPPER;

    static {
        var builder = JsonMapper.builder();
        DurqueServer.strictRequests().customize(builder);
        MAPPER = builder.build();
    }
}
