package io.github.jfluxmq.core.serializer;

import io.github.jfluxmq.core.message.JFluxMessage;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class JacksonMessageSerializerTest {

    private final JacksonMessageSerializer serializer = new JacksonMessageSerializer();

    record Payload(String id, int value) {}

    @Test
    void roundTrip_preservesAllFields() {
        var original = JFluxMessage.of("my-topic", new Payload("p1", 42), Map.of("k", "v"));

        String json = serializer.serialize(original);
        JFluxMessage<Payload> restored = serializer.deserialize(json, Payload.class);

        assertThat(restored.messageId()).isEqualTo(original.messageId());
        assertThat(restored.topic()).isEqualTo("my-topic");
        assertThat(restored.payload().id()).isEqualTo("p1");
        assertThat(restored.payload().value()).isEqualTo(42);
        assertThat(restored.headers()).containsEntry("k", "v");
    }

    @Test
    void roundTrip_withRetryCount() {
        var msg = JFluxMessage.of("t", new Payload("x", 1)).withRetryCount(2);
        String json = serializer.serialize(msg);
        JFluxMessage<Payload> restored = serializer.deserialize(json, Payload.class);

        assertThat(restored.retryCount()).isEqualTo(2);
    }
}
