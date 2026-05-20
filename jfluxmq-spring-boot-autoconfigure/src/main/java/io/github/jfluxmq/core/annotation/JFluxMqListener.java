package io.github.jfluxmq.core.annotation;

import java.lang.annotation.*;

/**
 * 标记一个方法为 JFluxMq 消息监听器。
 *
 * <p>被注解的方法必须有且只有一个参数，类型为以下两种之一：
 * <ul>
 *   <li>{@code JFluxMessage<T>} — 接收完整消息信封，可访问 messageId、headers、retryCount 等元数据</li>
 *   <li>{@code T}            — 只接收反序列化后的 payload，适合不需要元数据的场景</li>
 * </ul>
 *
 * <p>同一 {@code topic} 上注册多个监听器（或多实例部署），它们共同竞争消费消息，
 * 自动负载均衡。这是队列语义（非发布订阅）。
 *
 * <pre>{@code
 * @JFluxMqListener(topic = "order-queue", concurrency = 3, dedupEnabled = true)
 * public void onOrder(JFluxMessage<Order> message) { ... }
 * }</pre>
 */
@Target(ElementType.METHOD)
@Retention(RetentionPolicy.RUNTIME)
@Documented
public @interface JFluxMqListener {

    /** 监听的队列名称（必填）。 */
    String topic();

    /**
     * 并发消费线程数。
     * 同一 topic 下多个线程共同竞争消费，实现负载均衡。
     * 默认：{@code 1}
     */
    int concurrency() default 1;

    /**
     * 是否开启基于 {@code messageId} 的幂等去重。
     * 启用后，相同 messageId 在 TTL 内只会被处理一次（通过 Redis SETNX + TTL 保证原子性）。
     * 默认：{@code false}
     */
    boolean dedupEnabled() default false;

    /**
     * 去重 key 的过期时间（秒）。
     * 仅在 {@link #dedupEnabled()} 为 {@code true} 时生效。
     * 默认：{@code 86400}（24 小时）
     */
    long dedupTtlSeconds() default 86_400L;

    /**
     * 消费失败后的最大重试次数。
     * 重试在当前线程内按 {@link #retryDelayMs()} 间隔执行，
     * 重试耗尽后消息转入死信队列（DLQ）。
     * {@code 0} 表示失败后不重试，直接转 DLQ。
     * 默认：{@code 3}
     */
    int retryTimes() default 3;

    /**
     * 相邻两次重试之间的等待时间（毫秒）。
     * 默认：{@code 1000}（1 秒）
     */
    long retryDelayMs() default 1_000L;
}
