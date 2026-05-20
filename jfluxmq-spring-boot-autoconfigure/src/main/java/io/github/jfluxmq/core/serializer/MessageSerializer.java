package io.github.jfluxmq.core.serializer;

import io.github.jfluxmq.core.message.JFluxMessage;

/**
 * Strategy interface for converting {@link JFluxMessage} to/from a String stored in Redis.
 */
public interface MessageSerializer {

    /** Serialize a message to a String (JSON by default). */
    String serialize(JFluxMessage<?> message);

    /**
     * Deserialize a String back to an {@link JFluxMessage} using the supplied payload type.
     * The consumer's method parameter type is passed as {@code payloadType}.
     */
    <T> JFluxMessage<T> deserialize(String data, Class<T> payloadType);
}
