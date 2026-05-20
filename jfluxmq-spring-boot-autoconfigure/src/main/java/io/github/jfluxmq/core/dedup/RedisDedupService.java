package io.github.jfluxmq.core.dedup;

import org.redisson.api.RedissonClient;
import org.redisson.client.codec.StringCodec;

import java.time.Duration;

/**
 * Dedup implementation using Redis SETNX + TTL via Redisson.
 *
 * <p>Key pattern: {@code {keyPrefix}jfluxmq:dedup:{topic}:{messageId}}
 * The atomic {@code setIfAbsent} guarantees exactly-once marking even under
 * concurrent consumers.
 */
public class RedisDedupService implements DedupService {

    private static final String DEDUP_KEY_PATTERN = "jfluxmq:dedup:%s:%s";

    private final RedissonClient redissonClient;
    private final String keyPrefix;

    public RedisDedupService(RedissonClient redissonClient, String keyPrefix) {
        this.redissonClient = redissonClient;
        this.keyPrefix = keyPrefix;
    }

    @Override
    public boolean tryAcquire(String topic, String messageId, long ttlSeconds) {
        String key = keyPrefix + String.format(DEDUP_KEY_PATTERN, topic, messageId);
        return redissonClient.getBucket(key, StringCodec.INSTANCE)
                .setIfAbsent("1", Duration.ofSeconds(ttlSeconds));
    }
}
