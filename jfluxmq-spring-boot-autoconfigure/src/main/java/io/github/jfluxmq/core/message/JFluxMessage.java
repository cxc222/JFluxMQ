package io.github.jfluxmq.core.message;

import java.util.Map;
import java.util.UUID;

/**
 * Envelope for all messages flowing through JFluxMQ.
 *
 * <p>payloadClass is serialized alongside the payload so that the correct
 * Jackson type can be reconstructed without relying solely on the consumer
 * method signature (useful for DLQ inspection tools).
 */
public record JFluxMessage<T>(
        String messageId,
        String topic,
        String payloadClass,
        T payload,
        long timestamp,
        int retryCount,
        Map<String, String> headers
) {

    public static <T> JFluxMessage<T> of(String topic, T payload) {
        return new JFluxMessage<>(
                UUID.randomUUID().toString(),
                topic,
                payload.getClass().getName(),
                payload,
                System.currentTimeMillis(),
                0,
                Map.of()
        );
    }

    public static <T> JFluxMessage<T> of(String messageId, String topic, T payload) {
        return new JFluxMessage<>(
                messageId,
                topic,
                payload.getClass().getName(),
                payload,
                System.currentTimeMillis(),
                0,
                Map.of()
        );
    }

    public static <T> JFluxMessage<T> of(String topic, T payload, Map<String, String> headers) {
        return new JFluxMessage<>(
                UUID.randomUUID().toString(),
                topic,
                payload.getClass().getName(),
                payload,
                System.currentTimeMillis(),
                0,
                Map.copyOf(headers)
        );
    }

    public JFluxMessage<T> withRetryCount(int count) {
        return new JFluxMessage<>(messageId, topic, payloadClass, payload, timestamp, count, headers);
    }

    public JFluxMessage<T> withHeaders(Map<String, String> newHeaders) {
        return new JFluxMessage<>(messageId, topic, payloadClass, payload, timestamp, retryCount, newHeaders);
    }
}
