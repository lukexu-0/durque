package io.durque.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.durque.Submission;
import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.core.JacksonException;
import tools.jackson.core.exc.StreamConstraintsException;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.databind.json.JsonMapper;

class SubmissionJsonTest {
    private static final JsonMapper MAPPER;

    static {
        var factory = JsonFactory.builder();
        DurqueServer.requestConstraints().customize(factory);
        var builder = JsonMapper.builder(factory.build());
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

    @ParameterizedTest
    @ValueSource(
            strings = {",\"unknown\":true}", ",\"input\":\"other\"}", "}{}", "} null", "}garbage"})
    void theEntireDocumentMustBeOneUnambiguousSubmission(String suffix) {
        String body =
                """
                {"tenant":"shop","workflow":"order","version":1,"key":"42","input":"pickup"%s
                """
                        .formatted(suffix);
        assertThatThrownBy(() -> MAPPER.readValue(body, Submission.class))
                .isInstanceOf(JacksonException.class);
    }

    @Test
    void parserBoundsApplyBeforeBindingValuesToRecords() {
        exceedsLimit("[".repeat(17) + "]".repeat(17));
        exceedsLimit("9".repeat(65));
        exceedsLimit("{\"" + "k".repeat(256) + "\":0}");
        exceedsLimit("\"" + "x".repeat(300_000) + "\"");
    }

    private static void exceedsLimit(String document) {
        byte[] bytes = document.getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> MAPPER.readTree(bytes))
                .isInstanceOf(StreamConstraintsException.class);
    }
}
