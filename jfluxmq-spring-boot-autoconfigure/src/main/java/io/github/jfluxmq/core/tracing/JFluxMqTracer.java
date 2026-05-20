package io.github.jfluxmq.core.tracing;

import io.github.jfluxmq.core.message.Priority;
import io.github.jfluxmq.core.message.JFluxMessage;

/**
 * 追踪抽象接口，核心类通过此接口感知 trace，无需直接依赖 micrometer-tracing。
 *
 * <ul>
 *   <li>未引入 {@code micrometer-tracing} 时自动使用 {@link #NOOP}，零开销</li>
 *   <li>引入后自动切换到 {@code MicrometerJFluxMqTracer}，注入 W3C trace context</li>
 * </ul>
 */
public interface JFluxMqTracer {

    /**
     * 生产端 hook：在 XADD 前调用，将 trace context 注入消息 headers 并返回新消息。
     *
     * @param msg      原始消息
     * @param topic    目标 topic
     * @param priority 发送优先级
     * @return 注入了 trace headers 的新消息（NOOP 实现直接返回原对象）
     */
    <T> JFluxMessage<T> beforeSend(JFluxMessage<T> msg, String topic, Priority priority);

    /**
     * 消费端 hook：在调用监听方法前调用，从 headers 提取 trace context 并开启子 Span。
     *
     * @param msg   反序列化后的消息
     * @param topic 消息来源 topic
     * @return 处理完成后必须调用的 span finisher（无论成功失败）
     */
    Runnable beforeProcess(JFluxMessage<?> msg, String topic);

    /** 无追踪时的零开销实现。 */
    JFluxMqTracer NOOP = new JFluxMqTracer() {
        @Override
        public <T> JFluxMessage<T> beforeSend(JFluxMessage<T> msg, String topic, Priority priority) {
            return msg;
        }

        @Override
        public Runnable beforeProcess(JFluxMessage<?> msg, String topic) {
            return () -> {};
        }
    };
}
