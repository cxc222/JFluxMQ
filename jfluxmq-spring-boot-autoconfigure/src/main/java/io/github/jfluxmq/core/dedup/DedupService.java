package io.github.jfluxmq.core.dedup;

/**
 * Strategy for idempotent message deduplication.
 *
 * <p>Implementations must be thread-safe and atomic: two concurrent calls
 * with the same {@code (topic, messageId)} must return {@code true} for
 * exactly one of them.
 */
public interface DedupService {

    /**
     * Try to mark this message as being processed.
     *
     * @return {@code true} if the message is seen for the first time (proceed),
     *         {@code false} if it is a duplicate (skip)
     */
    boolean tryAcquire(String topic, String messageId, long ttlSeconds);
}
