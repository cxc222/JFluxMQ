package io.github.jfluxmq.autoconfigure;

import io.github.jfluxmq.core.annotation.JFluxMqListener;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * JFluxMq 全局配置项，前缀 {@code jfluxmq}。
 *
 * <p>单个消费端的配置（并发数、去重、重试）在 {@link JFluxMqListener} 上声明。
 * 底层队列已切换为 Redis Streams + Consumer Group，支持 ACK 机制（at-least-once 语义）。
 */
@ConfigurationProperties(prefix = "jfluxmq")
public class JFluxMqProperties {

    /** 总开关，设为 {@code false} 时禁用所有生产者和消费者。 */
    private boolean enabled = true;

    /**
     * Redis key 命名空间前缀，用于多业务共享 Redis 时隔离。
     * 默认：{@code jfluxmq:}
     */
    private String keyPrefix = "jfluxmq:";

    /**
     * 死信队列 key 后缀，死信 Stream key = {@code {prefix}{topic}{suffix}}。
     * 默认：{@code .dlq}
     */
    private String dlqSuffix = ".dlq";

    /**
     * Redis Streams Consumer Group 名称。
     * 同一 Group 内多个 Consumer 竞争消费（负载均衡）。
     * 默认：{@code jfluxmq}
     */
    private String groupName = "jfluxmq";

    /**
     * Consumer 名称前缀。完整 Consumer 名 = {@code {prefix}-{hostname}-{index}}，
     * 跨实例重启后同一 index 得到相同名称，便于 PEL 自动恢复。
     * 默认：{@code jfluxmq}
     */
    private String consumerNamePrefix = "jfluxmq";

    /**
     * XAUTOCLAIM 超时阈值（毫秒）。
     * 超过此时长未 ACK 的消息将被 PelReprocessingTask 认领并重新处理。
     * 默认：{@code 60000}（60 秒）
     */
    private long pelClaimTimeoutMs = 60_000L;

    /**
     * XAUTOCLAIM 每批处理数量。
     * 默认：{@code 100}
     */
    private int pelClaimBatchSize = 100;

    /**
     * PEL 重处理任务的触发间隔（毫秒）。
     * 默认：{@code 30000}（30 秒）
     */
    private long pelReprocessIntervalMs = 30_000L;

    /**
     * Stream 最大长度（近似裁剪 MAXLEN ~）。
     * 设为 {@code 0} 表示不限制长度。
     * 默认：{@code 100000}
     */
    private long streamMaxLen = 100_000L;

    /**
     * 空闲轮询间隔（毫秒）。
     * 当 HIGH / NORMAL / LOW 三个 Stream 均无新消息时，消费线程休眠该时长后再次轮询。
     * 值越小消息延迟越低，CPU 轮询开销越大；默认 50ms 在大多数场景下平衡良好。
     */
    private long idlePollIntervalMs = 50L;

    /** 优雅关闭等待时长（秒）。 */
    private long shutdownTimeoutSeconds = 30L;

    // -------------------------------------------------------------------------
    // Getters / Setters
    // -------------------------------------------------------------------------

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public String getKeyPrefix() { return keyPrefix; }
    public void setKeyPrefix(String keyPrefix) { this.keyPrefix = keyPrefix; }

    public String getDlqSuffix() { return dlqSuffix; }
    public void setDlqSuffix(String dlqSuffix) { this.dlqSuffix = dlqSuffix; }

    public String getGroupName() { return groupName; }
    public void setGroupName(String groupName) { this.groupName = groupName; }

    public String getConsumerNamePrefix() { return consumerNamePrefix; }
    public void setConsumerNamePrefix(String consumerNamePrefix) {
        this.consumerNamePrefix = consumerNamePrefix;
    }

    public long getPelClaimTimeoutMs() { return pelClaimTimeoutMs; }
    public void setPelClaimTimeoutMs(long pelClaimTimeoutMs) {
        this.pelClaimTimeoutMs = pelClaimTimeoutMs;
    }

    public int getPelClaimBatchSize() { return pelClaimBatchSize; }
    public void setPelClaimBatchSize(int pelClaimBatchSize) {
        this.pelClaimBatchSize = pelClaimBatchSize;
    }

    public long getPelReprocessIntervalMs() { return pelReprocessIntervalMs; }
    public void setPelReprocessIntervalMs(long pelReprocessIntervalMs) {
        this.pelReprocessIntervalMs = pelReprocessIntervalMs;
    }

    public long getStreamMaxLen() { return streamMaxLen; }
    public void setStreamMaxLen(long streamMaxLen) { this.streamMaxLen = streamMaxLen; }

    public long getIdlePollIntervalMs() { return idlePollIntervalMs; }
    public void setIdlePollIntervalMs(long idlePollIntervalMs) {
        this.idlePollIntervalMs = idlePollIntervalMs;
    }

    public long getShutdownTimeoutSeconds() { return shutdownTimeoutSeconds; }
    public void setShutdownTimeoutSeconds(long shutdownTimeoutSeconds) {
        this.shutdownTimeoutSeconds = shutdownTimeoutSeconds;
    }
}
