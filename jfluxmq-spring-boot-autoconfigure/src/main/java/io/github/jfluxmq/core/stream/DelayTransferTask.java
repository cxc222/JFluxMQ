package io.github.jfluxmq.core.stream;

import org.redisson.api.RBlockingDeque;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.stream.StreamAddArgs;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * 延迟消息转移任务（Runnable）。
 *
 * <p>Redisson {@code RDelayedQueue} 到期后会将消息推入辅助 deque（{@code {streamKey}:delay}）。
 * 本任务每 500ms 由 {@link java.util.concurrent.ScheduledExecutorService} 触发一次，
 * 对每个 delay deque 执行循环 RPOP，将取到的消息 XADD 到对应的 Redis Stream，
 * 从而让消息被 Consumer Group 正常消费。
 *
 * <h3>为什么需要中转</h3>
 * <p>Redisson {@code RDelayedQueue} 的目标必须是 {@code RBlockingQueue} / {@code RBlockingDeque}，
 * 不能直接写入 {@code RStream}，因此需要一层 delay buffer + 本任务定期转移。
 */
public class DelayTransferTask implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(DelayTransferTask.class);

    /** Stream 消息体字段名，与 JFluxMqTemplate 保持一致。 */
    private static final String FIELD = "p";

    private final RedissonClient redissonClient;
    /** delay deque key 列表，顺序与 delayKeyToStreamKey 对应。 */
    private final List<String> delayBufferKeys;
    /** delay deque key → 目标 Stream key 的映射。 */
    private final Map<String, String> delayKeyToStreamKey;
    /** Stream 最大长度，0 表示不限制。 */
    private final long streamMaxLen;

    /**
     * 构造延迟转移任务。
     *
     * @param redissonClient      Redisson 客户端
     * @param delayBufferKeys     所有 delay deque key 列表
     * @param delayKeyToStreamKey delay deque key 到目标 Stream key 的映射
     * @param streamMaxLen        Stream 最大长度（0 表示不限制）
     */
    public DelayTransferTask(RedissonClient redissonClient,
                             List<String> delayBufferKeys,
                             Map<String, String> delayKeyToStreamKey,
                             long streamMaxLen) {
        this.redissonClient = redissonClient;
        this.delayBufferKeys = List.copyOf(delayBufferKeys);
        this.delayKeyToStreamKey = Map.copyOf(delayKeyToStreamKey);
        this.streamMaxLen = streamMaxLen;
    }

    /**
     * 对每个 delay deque 循环 RPOP，将消息 XADD 到对应 Stream，直到 deque 为空。
     */
    @Override
    public void run() {
        for (String delayKey : delayBufferKeys) {
            transferOne(delayKey);
        }
    }

    /**
     * 将指定 delay deque 中所有已到期消息转移到对应的 Stream。
     *
     * @param delayKey delay deque key
     */
    private void transferOne(String delayKey) {
        String streamKey = delayKeyToStreamKey.get(delayKey);
        if (streamKey == null) {
            log.warn("DelayTransferTask: 找不到 delayKey={} 对应的 streamKey，跳过", delayKey);
            return;
        }
        RBlockingDeque<String> deque = redissonClient.getBlockingDeque(delayKey,
                StringCodec.INSTANCE);
        RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);

        int transferred = 0;
        String json;
        // 循环 RPOP 直到队列为空
        while ((json = deque.poll()) != null) {
            try {
                StreamAddArgs<String, String> addArgs = StreamAddArgs.entry(FIELD, json);
                if (streamMaxLen > 0) {
                    addArgs = addArgs.trimNonStrict().maxLen((int) streamMaxLen).noLimit();
                }
                stream.add(addArgs);
                transferred++;
            } catch (Exception e) {
                log.error("DelayTransferTask: 消息转入 Stream 失败 delayKey={} streamKey={}",
                        delayKey, streamKey, e);
                // 转移失败不重新入队，避免无限循环；消息已出 deque，依赖外部监控告警
            }
        }

        if (transferred > 0) {
            log.debug("DelayTransferTask: 转移 {} 条延迟消息 {} -> {}", transferred, delayKey, streamKey);
        }
    }
}
