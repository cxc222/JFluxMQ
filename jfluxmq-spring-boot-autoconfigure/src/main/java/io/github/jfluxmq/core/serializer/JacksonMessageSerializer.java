package io.github.jfluxmq.core.serializer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.github.jfluxmq.core.message.JFluxMessage;

public class JacksonMessageSerializer implements MessageSerializer {

    private final ObjectMapper objectMapper;

    public JacksonMessageSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /** Fallback constructor used when no Spring-managed ObjectMapper is available. */
    public JacksonMessageSerializer() {
        this.objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Override
    public String serialize(JFluxMessage<?> message) {
        try {
            return objectMapper.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            throw new JFluxMqSerializationException(
                    "Failed to serialize message id=" + message.messageId(), e);
        }
    }

    @Override
    public <T> JFluxMessage<T> deserialize(String data, Class<T> payloadType) {
        try {
            JavaType type = objectMapper.getTypeFactory()
                    .constructParametricType(JFluxMessage.class, payloadType);
            return objectMapper.readValue(data, type);
        } catch (JsonProcessingException e) {
            throw new JFluxMqSerializationException("Failed to deserialize message", e);
        }
    }
}
