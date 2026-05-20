package io.github.jfluxmq.core.tracing;

import io.github.jfluxmq.core.message.Priority;
import io.github.jfluxmq.core.message.JFluxMessage;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;

import java.util.HashMap;
import java.util.Map;

/**
 * 基于 Micrometer Tracing 的追踪实现（仅在 micrometer-tracing 位于 classpath 时注册）。
 *
 * <h3>生产端</h3>
 * <p>XADD 前通过 {@code tracer.spanBuilder()} 开启 PRODUCER span，再经
 * {@link Propagator#inject} 将 W3C {@code traceparent} / {@code tracestate}
 * 写入消息 headers，span 在序列化完成后立即结束。
 *
 * <h3>消费端</h3>
 * <p>XREADGROUP 取到消息后，通过 {@link Propagator#extract} 从 headers 还原跨进程父 context，
 * 以其为 parent 开启 CONSUMER span，span 在监听方法返回（含重试）后结束。
 */
public class MicrometerJFluxMqTracer implements JFluxMqTracer {

    private final Tracer tracer;
    private final Propagator propagator;

    public MicrometerJFluxMqTracer(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    @Override
    public <T> JFluxMessage<T> beforeSend(JFluxMessage<T> msg, String topic, Priority priority) {
        // spanBuilder() 继承当前 span 为 parent（如果有的话）
        Span span = tracer.spanBuilder()
                .name("jfluxmq send")
                .tag("messaging.system", "redis")
                .tag("messaging.destination.name", topic)
                .tag("jfluxmq.priority", priority.name())
                .tag("messaging.message_id", msg.messageId())
                .kind(Span.Kind.PRODUCER)
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            Map<String, String> headers = new HashMap<>(msg.headers() != null ? msg.headers() : Map.of());
            propagator.inject(span.context(), headers, (carrier, key, value) -> carrier.put(key, value));
            return msg.withHeaders(Map.copyOf(headers));
        } finally {
            span.end();
        }
    }

    @Override
    public Runnable beforeProcess(JFluxMessage<?> msg, String topic) {
        // extract() 返回 Span.Builder，其 parent 来自 headers 中的 traceparent
        Map<String, String> headers = msg.headers() != null ? msg.headers() : Map.of();
        Span span = propagator.extract(headers, (carrier, key) -> carrier.get(key))
                .name("jfluxmq consume")
                .tag("messaging.system", "redis")
                .tag("messaging.destination.name", topic)
                .tag("messaging.message_id", msg.messageId())
                .kind(Span.Kind.CONSUMER)
                .start();
        Tracer.SpanInScope scope = tracer.withSpan(span);
        return () -> {
            scope.close();
            span.end();
        };
    }
}
