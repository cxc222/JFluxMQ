package io.github.jfluxmq.core.consumer;

import io.github.jfluxmq.core.dedup.DedupService;
import io.github.jfluxmq.core.message.JFluxMessage;
import io.github.jfluxmq.core.serializer.MessageSerializer;
import io.github.jfluxmq.core.tracing.JFluxMqTracer;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.StreamMessageId;
import org.redisson.api.stream.StreamAddArgs;
import org.redisson.api.stream.StreamReadGroupArgs;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.ReflectionUtils;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 单线程 Stream 消费者，按 HIGH → NORMAL → LOW 优先级顺序 XREADGROUP 轮询，
 * 处理成功后 XACK，失败重试，耗尽后转入 DLQ Stream。
 *
 * <h3>启动流程</h3>
 * <ol>
 *   <li>调用 {@link #drainOwnPel()} 先排空本 Consumer 自己的 PEL（同实例 crash 恢复）</li>
 *   <li>进入主循环：按优先级依次 XREADGROUP neverDelivered（{@code >}），
 *       有消息则处理，无则 sleep(idlePollIntervalMs)</li>
 * </ol>
 *
 * <h3>ACK 语义</h3>
 * <ul>
 *   <li>处理成功 → XACK</li>
 *   <li>处理失败并重试耗尽 → XADD 到 DLQ Stream + XACK</li>
 *   <li>Consumer crash → 消息留在 PEL，由 {@code PelReprocessingTask} XAUTOCLAIM 恢复</li>
 * </ul>
 */
public class ConsumerWorker implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(ConsumerWorker.class);

    /** Stream 消息体字段名，与 JFluxMqTemplate 保持一致。 */
    static final String FIELD = "p";

    private final RedissonClient redissonClient;
    /** 按 HIGH → NORMAL → LOW 顺序排列的 Stream key 列表。 */
    private final List<String> priorityStreamKeys;
    private final String groupName;
    private final String consumerName;
    private final String dlqStreamKey;
    private final JFluxMqListenerEndpoint endpoint;
    private final DedupService dedupService;
    private final MessageSerializer serializer;
    private final JFluxMqTracer jFluxMqTracer;
    private final long idlePollIntervalMs;
    private volatile boolean running = true;

    /**
     * 构造 Stream 消费者。
     *
     * @param redissonClient      Redisson 客户端
     * @param priorityStreamKeys  按 HIGH→NORMAL→LOW 顺序排列的 Stream key 列表
     * @param groupName           Consumer Group 名称
     * @param consumerName        本 Consumer 唯一名称（{prefix}-{hostname}-{index}）
     * @param dlqStreamKey        死信 Stream key
     * @param endpoint            监听端点元数据
     * @param dedupService        去重服务
     * @param serializer          消息序列化器
     * @param idlePollIntervalMs  空闲轮询间隔（毫秒）
     */
    public ConsumerWorker(RedissonClient redissonClient,
                          List<String> priorityStreamKeys,
                          String groupName,
                          String consumerName,
                          String dlqStreamKey,
                          JFluxMqListenerEndpoint endpoint,
                          DedupService dedupService,
                          MessageSerializer serializer,
                          JFluxMqTracer jFluxMqTracer,
                          long idlePollIntervalMs) {
        this.redissonClient = redissonClient;
        this.priorityStreamKeys = List.copyOf(priorityStreamKeys);
        this.groupName = groupName;
        this.consumerName = consumerName;
        this.dlqStreamKey = dlqStreamKey;
        this.endpoint = endpoint;
        this.dedupService = dedupService;
        this.serializer = serializer;
        this.jFluxMqTracer = jFluxMqTracer;
        this.idlePollIntervalMs = idlePollIntervalMs;
    }

    @Override
    public void run() {
        log.info("ConsumerWorker 启动 consumer={} endpoint={} thread={}",
                consumerName, endpoint, Thread.currentThread().getName());

        // 启动时先排空自己 PEL，恢复上次 crash 遗留的消息
        drainOwnPel();

        // 主消费循环
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                StreamEntry entry = pollNew();
                if (entry != null) {
                    processEntry(entry);
                } else {
                    sleepQuietly(idlePollIntervalMs);
                }
            } catch (Exception e) {
                if (Thread.currentThread().isInterrupted()) {
                    break;
                }
                log.error("ConsumerWorker 未预期异常 consumer={} endpoint={}", consumerName, endpoint, e);
                sleepQuietly(idlePollIntervalMs);
            }
        }
        log.info("ConsumerWorker 停止 consumer={} endpoint={}", consumerName, endpoint);
    }

    /**
     * 按 HIGH → NORMAL → LOW 优先级顺序 XREADGROUP（neverDelivered = {@code >}），
     * 返回第一条可消费消息；所有队列均无新消息时返回 null。
     *
     * @return 下一条消息的封装，无消息时为 null
     */
    private StreamEntry pollNew() {
        for (String streamKey : priorityStreamKeys) {
            RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);
            // XREADGROUP GROUP {group} {consumer} COUNT 1 STREAMS {key} >
            Map<StreamMessageId, Map<String, String>> messages =
                    stream.readGroup(groupName, consumerName,
                            StreamReadGroupArgs.neverDelivered().count(1));
            if (messages != null && !messages.isEmpty()) {
                Map.Entry<StreamMessageId, Map<String, String>> first =
                        messages.entrySet().iterator().next();
                String json = first.getValue().get(FIELD);
                if (json == null) {
                    // 字段缺失，直接 ACK 跳过，避免永久阻塞
                    log.warn("pollNew: 消息缺少字段 '{}' streamKey={} msgId={}",
                            FIELD, streamKey, first.getKey());
                    stream.ack(groupName, first.getKey());
                    continue;
                }
                return new StreamEntry(streamKey, first.getKey(), json);
            }
        }
        return null;
    }

    /**
     * 启动时排空本 Consumer 自己 PEL 中遗留的消息（同实例 crash 恢复）。
     *
     * <p>通过 XREADGROUP greaterThan(MIN) 循环读取，直到无更多 pending 消息。
     */
    private void drainOwnPel() {
        log.debug("ConsumerWorker drainOwnPel 开始 consumer={}", consumerName);
        for (String streamKey : priorityStreamKeys) {
            RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);
            // 循环读取本 Consumer 的所有 pending 消息
            while (true) {
                Map<StreamMessageId, Map<String, String>> pending =
                        stream.readGroup(groupName, consumerName,
                                StreamReadGroupArgs.greaterThan(StreamMessageId.MIN).count(10));
                if (pending == null || pending.isEmpty()) {
                    break;
                }
                for (Map.Entry<StreamMessageId, Map<String, String>> entry : pending.entrySet()) {
                    StreamMessageId msgId = entry.getKey();
                    String json = entry.getValue().get(FIELD);
                    if (json == null) {
                        log.warn("drainOwnPel: 消息缺少字段 '{}' streamKey={} msgId={}",
                                FIELD, streamKey, msgId);
                        stream.ack(groupName, msgId);
                        continue;
                    }
                    processEntry(new StreamEntry(streamKey, msgId, json));
                }
            }
        }
        log.debug("ConsumerWorker drainOwnPel 完成 consumer={}", consumerName);
    }

    /**
     * 处理单条 Stream 消息：反序列化 → 去重检查 → 调用监听方法 → ACK / DLQ。
     *
     * @param entry 消息封装
     */
    private void processEntry(StreamEntry entry) {
        RStream<String, String> stream = redissonClient.getStream(entry.streamKey(),
                StringCodec.INSTANCE);
        JFluxMessage<?> message;
        try {
            message = serializer.deserialize(entry.json(), endpoint.getPayloadType());
        } catch (Exception e) {
            log.error("processEntry: 反序列化失败，丢弃消息 consumer={} streamKey={} msgId={}",
                    consumerName, entry.streamKey(), entry.msgId(), e);
            // 反序列化失败无法重试，直接 XACK 跳过
            ackQuietly(stream, entry.msgId());
            return;
        }

        // 去重检查
        if (endpoint.isDedupEnabled()) {
            boolean acquired = dedupService.tryAcquire(
                    endpoint.getTopic(), message.messageId(), endpoint.getDedupTtlSeconds());
            if (!acquired) {
                log.debug("processEntry: 重复消息跳过 topic={} messageId={}",
                        endpoint.getTopic(), message.messageId());
                ackQuietly(stream, entry.msgId());
                return;
            }
        }

        // 执行监听方法（含重试），成功则 XACK，失败耗尽则转 DLQ 后 XACK
        // 若已配置追踪，从消息 headers 提取 trace context 并开启 CONSUMER span
        Runnable finishSpan = jFluxMqTracer.beforeProcess(message, endpoint.getTopic());
        try {
            invokeWithRetry(stream, entry.msgId(), message, entry.json());
        } finally {
            finishSpan.run();
        }
    }

    /**
     * 带重试的监听方法调用。
     *
     * <p>成功后执行 XACK；失败重试 {@code retryTimes} 次后将原始 JSON 写入 DLQ Stream，然后 XACK。
     *
     * @param stream      源 Stream
     * @param msgId       消息 ID
     * @param message     反序列化后的消息
     * @param originalJson 原始 JSON（用于写入 DLQ）
     */
    private void invokeWithRetry(RStream<String, String> stream,
                                 StreamMessageId msgId,
                                 JFluxMessage<?> message,
                                 String originalJson) {
        int maxAttempts = endpoint.getRetryTimes() + 1;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                invoke(message);
                // 成功，XACK
                ackQuietly(stream, msgId);
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                if (attempt < maxAttempts) {
                    log.warn("invokeWithRetry: 消费失败 attempt={}/{} 将在 {}ms 后重试 consumer={} topic={} messageId={}",
                            attempt, maxAttempts - 1, endpoint.getRetryDelayMs(),
                            consumerName, endpoint.getTopic(), message.messageId(), e);
                    sleepQuietly(endpoint.getRetryDelayMs());
                } else {
                    log.error("invokeWithRetry: 消费失败已达最大重试次数 {}，转入 DLQ consumer={} topic={} messageId={}",
                            maxAttempts, consumerName, endpoint.getTopic(), message.messageId(), e);
                    sendToDlq(originalJson);
                    ackQuietly(stream, msgId);
                }
            }
        }
    }

    /**
     * 通过反射调用 {@link JFluxMqListenerEndpoint} 中的监听方法。
     *
     * @param message 消息封装
     * @throws Exception 监听方法抛出的任意异常
     */
    private void invoke(JFluxMessage<?> message) throws Exception {
        Object arg = endpoint.isUsesJFluxMessage() ? message : message.payload();
        ReflectionUtils.makeAccessible(endpoint.getMethod());
        endpoint.getMethod().invoke(endpoint.getBean(), arg);
    }

    /**
     * 将消息 XADD 到死信 Stream。
     *
     * @param json 原始消息 JSON
     */
    private void sendToDlq(String json) {
        try {
            RStream<String, String> dlqStream = redissonClient.getStream(dlqStreamKey,
                    StringCodec.INSTANCE);
            dlqStream.add(StreamAddArgs.entry(FIELD, json));
        } catch (Exception e) {
            log.error("sendToDlq: 推送 DLQ 失败 dlqStreamKey={} consumer={}",
                    dlqStreamKey, consumerName, e);
        }
    }

    /**
     * 安静地执行 XACK，忽略异常（记录日志）。
     *
     * @param stream Stream 引用
     * @param msgId  消息 ID
     */
    private void ackQuietly(RStream<String, String> stream, StreamMessageId msgId) {
        try {
            stream.ack(groupName, msgId);
        } catch (Exception e) {
            log.error("ackQuietly: XACK 失败 consumer={} msgId={}", consumerName, msgId, e);
        }
    }

    private void sleepQuietly(long ms) {
        try {
            TimeUnit.MILLISECONDS.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** 停止消费循环（由容器在 shutdown 时调用）。 */
    public void stop() {
        this.running = false;
    }

    // -------------------------------------------------------------------------
    // 内部数据结构
    // -------------------------------------------------------------------------

    /**
     * 单条 Stream 消息的封装，避免方法间传递多个参数。
     *
     * @param streamKey 来源 Stream key
     * @param msgId     Stream 消息 ID
     * @param json      消息 JSON 内容（字段 "p" 的值）
     */
    private record StreamEntry(String streamKey, StreamMessageId msgId, String json) {}
}
