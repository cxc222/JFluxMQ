package io.github.jfluxmq.core;

import io.github.jfluxmq.autoconfigure.JFluxMqProperties;
import io.github.jfluxmq.core.message.Priority;
import io.github.jfluxmq.core.message.JFluxMessage;
import io.github.jfluxmq.core.serializer.MessageSerializer;
import io.github.jfluxmq.core.tracing.JFluxMqTracer;
import org.redisson.api.RBlockingDeque;
import org.redisson.api.RDelayedQueue;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.stream.StreamAddArgs;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 消息发送模板，支持普通发送、幂等发送、携带头信息发送、延迟发送，
 * 所有方法均提供可选的 {@link Priority} 参数。
 *
 * <p>底层存储已切换为 Redis Streams：
 * <ul>
 *   <li>普通发送：XADD 到对应优先级的 Stream key</li>
 *   <li>延迟发送：通过 Redisson {@code RDelayedQueue} 写入辅助 delay deque
 *       （key = {@code {streamKey}:delay}），由 {@code DelayTransferTask} 定期转入 Stream</li>
 * </ul>
 *
 * <p>不传 Priority 时默认使用 {@link Priority#NORMAL}，
 * 其 Redis key 与旧版本保持一致（{@code {prefix}{topic}}），向后兼容。
 */
public class JFluxMqTemplate {

    private static final Logger log = LoggerFactory.getLogger(JFluxMqTemplate.class);

    /** Stream 消息体字段名，使用单字符降低 Redis 内存占用。 */
    static final String FIELD = "p";

    private final RedissonClient redissonClient;
    private final MessageSerializer serializer;
    private final String keyPrefix;
    /** Stream 最大长度，0 表示不限制。 */
    private final long streamMaxLen;
    private final JFluxMqTracer jFluxMqTracer;

    /**
     * 完整构造器（由 AutoConfiguration 调用）。
     */
    public JFluxMqTemplate(RedissonClient redissonClient, MessageSerializer serializer,
                           JFluxMqProperties props, JFluxMqTracer jFluxMqTracer) {
        this.redissonClient = redissonClient;
        this.serializer = serializer;
        this.keyPrefix = props.getKeyPrefix();
        this.streamMaxLen = props.getStreamMaxLen();
        this.jFluxMqTracer = jFluxMqTracer;
    }

    /** 无追踪版构造器（向后兼容）。 */
    public JFluxMqTemplate(RedissonClient redissonClient, MessageSerializer serializer,
                           JFluxMqProperties props) {
        this(redissonClient, serializer, props, JFluxMqTracer.NOOP);
    }

    /** 测试/内嵌用途构造器（keyPrefix 直接传入，无追踪）。 */
    public JFluxMqTemplate(RedissonClient redissonClient, MessageSerializer serializer,
                           String keyPrefix) {
        this.redissonClient = redissonClient;
        this.serializer = serializer;
        this.keyPrefix = keyPrefix;
        this.streamMaxLen = 100_000L;
        this.jFluxMqTracer = JFluxMqTracer.NOOP;
    }

    // -------------------------------------------------------------------------
    // 普通发送
    // -------------------------------------------------------------------------

    /** 自动生成 messageId，默认 NORMAL 优先级。 */
    public <T> String send(String topic, T payload) {
        return send(topic, payload, Priority.NORMAL);
    }

    /** 自动生成 messageId，指定优先级。 */
    public <T> String send(String topic, T payload, Priority priority) {
        JFluxMessage<T> msg = JFluxMessage.of(topic, payload);
        doSend(topic, msg, priority);
        return msg.messageId();
    }

    /** 指定 messageId（幂等生产），默认 NORMAL 优先级。 */
    public <T> String send(String topic, T payload, String messageId) {
        return send(topic, payload, messageId, Priority.NORMAL);
    }

    /** 指定 messageId，指定优先级。 */
    public <T> String send(String topic, T payload, String messageId, Priority priority) {
        JFluxMessage<T> msg = JFluxMessage.of(messageId, topic, payload);
        doSend(topic, msg, priority);
        return msg.messageId();
    }

    /** 携带自定义头信息，默认 NORMAL 优先级。 */
    public <T> String send(String topic, T payload, Map<String, String> headers) {
        return send(topic, payload, headers, Priority.NORMAL);
    }

    /** 携带自定义头信息，指定优先级。 */
    public <T> String send(String topic, T payload, Map<String, String> headers, Priority priority) {
        JFluxMessage<T> msg = JFluxMessage.of(topic, payload, headers);
        doSend(topic, msg, priority);
        return msg.messageId();
    }

    // -------------------------------------------------------------------------
    // 延迟发送
    // -------------------------------------------------------------------------

    /**
     * 延迟发送，默认 NORMAL 优先级。
     *
     * <p>实现机制：消息先写入辅助 deque（key = {@code {streamKey}:delay}），
     * 由 {@code DelayTransferTask} 每 500ms 将到期消息 RPOP 后 XADD 到对应 Stream。
     * 到期后消息进入对应优先级 Stream，被 Consumer Group 正常消费。
     */
    public <T> String sendDelayed(String topic, T payload, long delay, TimeUnit unit) {
        return sendDelayed(topic, payload, delay, unit, Priority.NORMAL);
    }

    /**
     * 延迟发送，指定优先级。
     *
     * <p>实现机制：消息先写入辅助 deque（key = {@code {streamKey}:delay}），
     * 由 {@code DelayTransferTask} 每 500ms 将到期消息 RPOP 后 XADD 到对应 Stream。
     */
    public <T> String sendDelayed(String topic, T payload, long delay, TimeUnit unit,
                                  Priority priority) {
        JFluxMessage<T> msg = JFluxMessage.of(topic, payload);
        String json = serializer.serialize(msg);
        // 延迟缓冲区 key：streamKey + ":delay"
        String streamKey = buildKey(topic, priority);
        String delayKey = streamKey + ":delay";
        RBlockingDeque<String> delayDeque = redissonClient.getBlockingDeque(delayKey,
                StringCodec.INSTANCE);
        RDelayedQueue<String> delayedQueue = redissonClient.getDelayedQueue(delayDeque);
        delayedQueue.offer(json, delay, unit);
        log.debug("延迟消息写入 delay buffer topic={} priority={} delayKey={} delay={}{} messageId={}",
                topic, priority, delayKey, delay, unit, msg.messageId());
        return msg.messageId();
    }

    // -------------------------------------------------------------------------
    // 内部工具
    // -------------------------------------------------------------------------

    /**
     * 将消息 XADD 到对应优先级的 Redis Stream。
     * 若 streamMaxLen > 0，则附加近似裁剪（MAXLEN ~）。
     * 若已配置追踪，在 XADD 前注入 trace context 到消息 headers。
     */
    private <T> void doSend(String topic, JFluxMessage<T> msg, Priority priority) {
        msg = jFluxMqTracer.beforeSend(msg, topic, priority);
        String json = serializer.serialize(msg);
        String streamKey = buildKey(topic, priority);
        RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);
        StreamAddArgs<String, String> addArgs = StreamAddArgs.entry(FIELD, json);
        if (streamMaxLen > 0) {
            // 近似裁剪（XADD MAXLEN ~）：trim() 返回 StreamTrimStrategyArgs，
            // .maxLen(n) 返回 StreamTrimLimitArgs，.noLimit() 最终返回 StreamAddArgs
            addArgs = addArgs.trimNonStrict().maxLen((int) streamMaxLen).noLimit();
        }
        stream.add(addArgs);
        log.debug("消息 XADD 到 Stream topic={} priority={} streamKey={} messageId={}",
                topic, priority, streamKey, msg.messageId());
    }

    /**
     * 构造 Redis Stream key。
     * NORMAL 映射到无后缀的原始 key，保持与旧版本的向后兼容性。
     */
    public String buildKey(String topic, Priority priority) {
        if (priority == Priority.NORMAL) {
            return keyPrefix + topic;
        }
        return keyPrefix + topic + ":" + priority.name();
    }

    /** 兼容旧调用，等同于 {@code buildKey(topic, Priority.NORMAL)}。 */
    public String buildKey(String topic) {
        return buildKey(topic, Priority.NORMAL);
    }
}
