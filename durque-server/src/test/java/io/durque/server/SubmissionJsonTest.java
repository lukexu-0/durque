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

    @Test
    void explicitLatestVersionAcceptsOpaqueText() {
        var request =
                MAPPER.readValue(
                        """
                        {"tenant":"shop","workflow":"order","version":0,"key":"42","input":" 001 "}
                        """,
                        Submission.class);
        assertThat(request).isEqualTo(new Submission("shop", "order", 0, "42", " 001 "));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "\"version\":0.5,", "\"version\":\"0\",", "\"version\":null,"})
    void malformedVersionsCannotSilentlyChooseLatest(String version) {
        String body =
                """
                {"tenant":"shop","workflow":"order",%s"key":"42","input":"pickup"}
                """
                        .formatted(version);
        assertThatThrownBy(() -> MAPPER.readValue(body, Submission.class))
                .isInstanceOf(JacksonException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"42", "false", "\"42\",\"key\":\"43\""})
    void ambiguousKeysCannotBecomeValidIdempotencyKeys(String key) {
        String body =
                """
                {"tenant":"shop","workflow":"order","version":1,"key":%s,"input":"pickup"}
                """
                        .formatted(key);
        assertThatThrownBy(() -> MAPPER.readValue(body, Submission.class))
                .isInstanceOf(JacksonException.class);
    }
}
