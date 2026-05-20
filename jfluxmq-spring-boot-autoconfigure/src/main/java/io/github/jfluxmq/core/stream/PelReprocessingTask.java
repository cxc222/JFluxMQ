package io.github.jfluxmq.core.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.redisson.api.AutoClaimResult;
import org.redisson.api.RStream;
import org.redisson.api.RedissonClient;
import org.redisson.api.StreamMessageId;
import org.redisson.api.stream.StreamAddArgs;
import org.redisson.client.codec.StringCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * PEL（Pending Entry List）重处理任务（Runnable）。
 *
 * <p>后台定时任务，通过 XAUTOCLAIM 将宕机 Consumer 遗留的、超过
 * {@code pelClaimTimeoutMs} 未 ACK 的消息认领并重新处理：
 * <ul>
 *   <li>retryCount + 1 &gt; maxRetries → XADD 到 DLQ Stream + XACK</li>
 *   <li>retryCount + 1 &lt;= maxRetries → 更新 retryCount 后 XADD 回原 Stream + XACK</li>
 * </ul>
 *
 * <p>使用独立 consumerName {@code jfluxmq-reprocessor}，与正常消费 Consumer 隔离。
 *
 * <h3>分页处理</h3>
 * <p>对每个 streamKey 循环调用 XAUTOCLAIM（nextId 从 "0-0" 开始），
 * 直到返回的 nextId 为 {@link StreamMessageId#MIN}（即回到 0-0，表示扫描完毕）。
 */
public class PelReprocessingTask implements Runnable {

    private static final Logger log = LoggerFactory.getLogger(PelReprocessingTask.class);

    /** Stream 消息体字段名，与 JFluxMqTemplate 保持一致。 */
    static final String FIELD = "p";

    /** PEL 重处理专用的 Consumer 名称，与正常消费者区分。 */
    private static final String REPROCESSOR_CONSUMER = "jfluxmq-reprocessor";

    private final RedissonClient redissonClient;
    private final ObjectMapper objectMapper;
    private final String groupName;
    private final long pelClaimTimeoutMs;
    private final int pelClaimBatchSize;
    private final long streamMaxLen;
    /** 每个 topic 的 PEL 重处理配置列表。 */
    private final List<PelTopicConfig> topicConfigs;

    /**
     * 描述单个 topic 的 PEL 重处理配置。
     *
     * @param streamKeys   该 topic 的所有优先级 Stream key 列表（HIGH/NORMAL/LOW）
     * @param dlqStreamKey 死信 Stream key
     * @param maxRetries   最大重试次数（超过则转 DLQ）
     */
    public record PelTopicConfig(
            List<String> streamKeys,
            String dlqStreamKey,
            int maxRetries
    ) {}

    /**
     * 构造 PEL 重处理任务。
     *
     * @param redissonClient     Redisson 客户端
     * @param objectMapper       Jackson ObjectMapper，用于解析/修改 retryCount 字段
     * @param groupName          Consumer Group 名称
     * @param pelClaimTimeoutMs  XAUTOCLAIM 超时阈值（毫秒）
     * @param pelClaimBatchSize  XAUTOCLAIM 每批处理数量
     * @param streamMaxLen       Stream 最大长度（0 表示不限制）
     * @param topicConfigs       所有 topic 的 PEL 配置
     */
    public PelReprocessingTask(RedissonClient redissonClient,
                               ObjectMapper objectMapper,
                               String groupName,
                               long pelClaimTimeoutMs,
                               int pelClaimBatchSize,
                               long streamMaxLen,
                               List<PelTopicConfig> topicConfigs) {
        this.redissonClient = redissonClient;
        this.objectMapper = objectMapper;
        this.groupName = groupName;
        this.pelClaimTimeoutMs = pelClaimTimeoutMs;
        this.pelClaimBatchSize = pelClaimBatchSize;
        this.streamMaxLen = streamMaxLen;
        this.topicConfigs = List.copyOf(topicConfigs);
    }

    /**
     * 对所有 topic 的所有 Stream key 执行 XAUTOCLAIM，处理超时未 ACK 的 PEL 消息。
     */
    @Override
    public void run() {
        for (PelTopicConfig config : topicConfigs) {
            for (String streamKey : config.streamKeys()) {
                try {
                    processStreamPel(streamKey, config.dlqStreamKey(), config.maxRetries());
                } catch (Exception e) {
                    log.error("PelReprocessingTask: 处理 PEL 异常 streamKey={}", streamKey, e);
                }
            }
        }
    }

    /**
     * 对单个 Stream 执行分页 XAUTOCLAIM，直到 nextId 回到 MIN（0-0）。
     *
     * <p>Redisson 3.27.x 的 {@code RStream.autoClaim} 签名：
     * {@code autoClaim(group, consumer, idleTime, timeUnit, startId, count)}
     *
     * @param streamKey    待处理的 Stream key
     * @param dlqStreamKey 死信 Stream key
     * @param maxRetries   最大重试次数
     */
    private void processStreamPel(String streamKey, String dlqStreamKey, int maxRetries) {
        RStream<String, String> stream = redissonClient.getStream(streamKey, StringCodec.INSTANCE);
        // 分页起始 ID，从最小值开始扫描
        StreamMessageId nextId = StreamMessageId.MIN;

        do {
            AutoClaimResult<String, String> result;
            try {
                // XAUTOCLAIM group consumer minIdleTime startId count
                result = stream.autoClaim(
                        groupName,
                        REPROCESSOR_CONSUMER,
                        pelClaimTimeoutMs,
                        TimeUnit.MILLISECONDS,
                        nextId,
                        pelClaimBatchSize);
            } catch (Exception e) {
                log.error("PelReprocessingTask: XAUTOCLAIM 失败 streamKey={} nextId={}",
                        streamKey, nextId, e);
                break;
            }

            if (result == null) {
                break;
            }

            Map<StreamMessageId, Map<String, String>> messages = result.getMessages();
            if (messages == null || messages.isEmpty()) {
                break;
            }

            for (Map.Entry<StreamMessageId, Map<String, String>> entry : messages.entrySet()) {
                StreamMessageId msgId = entry.getKey();
                Map<String, String> fields = entry.getValue();
                String json = fields.get(FIELD);
                if (json == null) {
                    log.warn("PelReprocessingTask: 消息缺少字段 '{}' streamKey={} msgId={}",
                            FIELD, streamKey, msgId);
                    // 无法处理，直接 ACK 避免永久卡在 PEL
                    ackQuietly(stream, msgId);
                    continue;
                }
                handleClaimedMessage(stream, streamKey, dlqStreamKey, msgId, json, maxRetries);
            }

            nextId = result.getNextId();
            // nextId 等于 MIN（0-0）表示已扫描到头部，退出循环
        } while (nextId != null && !StreamMessageId.MIN.equals(nextId));
    }

    /**
     * 处理单条认领到的 PEL 消息：判断是否超出重试次数，决定转 DLQ 还是重新入队。
     *
     * @param stream       源 Stream
     * @param streamKey    源 Stream key
     * @param dlqStreamKey 死信 Stream key
     * @param msgId        消息 ID
     * @param json         消息 JSON 内容
     * @param maxRetries   最大重试次数
     */
    private void handleClaimedMessage(RStream<String, String> stream,
                                      String streamKey,
                                      String dlqStreamKey,
                                      StreamMessageId msgId,
                                      String json,
                                      int maxRetries) {
        try {
            // 解析 retryCount 字段
            ObjectNode node = (ObjectNode) objectMapper.readTree(json);
            int retryCount = node.has("retryCount") ? node.get("retryCount").asInt(0) : 0;
            int newRetryCount = retryCount + 1;

            if (newRetryCount > maxRetries) {
                // 超出重试次数，转入 DLQ
                log.warn("PelReprocessingTask: 消息超出最大重试次数 {}，转入 DLQ streamKey={} msgId={}",
                        maxRetries, streamKey, msgId);
                xaddToStream(dlqStreamKey, json);
            } else {
                // 更新 retryCount 后重新入队
                node.put("retryCount", newRetryCount);
                String updatedJson = objectMapper.writeValueAsString(node);
                log.debug("PelReprocessingTask: 消息重新入队 retryCount={} streamKey={} msgId={}",
                        newRetryCount, streamKey, msgId);
                xaddToStream(streamKey, updatedJson);
            }
        } catch (Exception e) {
            log.error("PelReprocessingTask: 解析/重入队消息失败 streamKey={} msgId={}",
                    streamKey, msgId, e);
            // 解析失败时仍尝试写 DLQ，避免消息丢失
            try {
                xaddToStream(dlqStreamKey, json);
            } catch (Exception ex) {
                log.error("PelReprocessingTask: 写入 DLQ 也失败 dlqStreamKey={}", dlqStreamKey, ex);
            }
        }

        // 无论成功与否，最终 XACK 当前消息，将其从 PEL 移除
        ackQuietly(stream, msgId);
    }

    /**
     * XADD 消息到指定 Stream key。
     *
     * @param streamKey 目标 Stream key
     * @param json      消息 JSON 内容
     */
    private void xaddToStream(String streamKey, String json) {
        RStream<String, String> target = redissonClient.getStream(streamKey, StringCodec.INSTANCE);
        StreamAddArgs<String, String> addArgs = StreamAddArgs.entry(FIELD, json);
        if (streamMaxLen > 0) {
            addArgs = addArgs.trimNonStrict().maxLen((int) streamMaxLen).noLimit();
        }
        target.add(addArgs);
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
            log.error("PelReprocessingTask: XACK 失败 msgId={}", msgId, e);
        }
    }
}
