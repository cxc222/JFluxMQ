package io.github.jfluxmq.core.tracing;

import io.github.jfluxmq.core.message.Priority;
import io.github.jfluxmq.core.message.JFluxMessage;
import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.context.propagation.TextMapSetter;

import java.util.HashMap;
import java.util.Map;

/**
 * 基于 OpenTelemetry API 的追踪实现，适用于 {@code -javaagent:opentelemetry-javaagent.jar} 方式。
 *
 * <p>通过 {@link GlobalOpenTelemetry#get()} 接入 javaagent 在启动时注入的全局 OTel 实例，
 * 用户业务项目无需引入任何 OTel / Micrometer 依赖。
 *
 * <p>若未挂载 javaagent，{@link GlobalOpenTelemetry#get()} 返回 NOOP 实现，
 * 所有操作为空操作，零性能开销。
 *
 * <p>优先级低于 {@code MicrometerJFluxMqTracer}：当 {@code micrometer-tracing} 在 classpath
 * 上时，自动切换到 Micrometer 实现；仅在 Micrometer 不可用时才激活本类。
 */
public class OpenTelemetryJFluxMqTracer implements JFluxMqTracer {

    private static final String INSTRUMENTATION_NAME = "io.github.jfluxmq";

    private final Tracer tracer;
    private final TextMapPropagator propagator;

    private static final TextMapSetter<Map<String, String>> SETTER = Map::put;
    private static final TextMapGetter<Map<String, String>> GETTER = new TextMapGetter<>() {
        @Override
        public Iterable<String> keys(Map<String, String> carrier) {
            return carrier.keySet();
        }
        @Override
        public String get(Map<String, String> carrier, String key) {
            return carrier.get(key);
        }
    };

    public OpenTelemetryJFluxMqTracer() {
        var otel = GlobalOpenTelemetry.get();
        this.tracer = otel.getTracer(INSTRUMENTATION_NAME);
        this.propagator = otel.getPropagators().getTextMapPropagator();
    }

    @Override
    public <T> JFluxMessage<T> beforeSend(JFluxMessage<T> msg, String topic, Priority priority) {
        Span span = tracer.spanBuilder("jfluxmq send")
                .setSpanKind(SpanKind.PRODUCER)
                .setAttribute("messaging.system", "redis")
                .setAttribute("messaging.destination.name", topic)
                .setAttribute("messaging.message_id", msg.messageId())
                .setAttribute("jfluxmq.priority", priority.name())
                .startSpan();
        try (Scope ignored = span.makeCurrent()) {
            Map<String, String> headers = new HashMap<>(msg.headers() != null ? msg.headers() : Map.of());
            // 将当前 trace context（含 span）注入消息 headers（W3C traceparent/tracestate）
            propagator.inject(Context.current(), headers, SETTER);
            return msg.withHeaders(Map.copyOf(headers));
        } finally {
            span.end();
        }
    }

    @Override
    public Runnable beforeProcess(JFluxMessage<?> msg, String topic) {
        Map<String, String> headers = msg.headers() != null ? msg.headers() : Map.of();
        // 从消息 headers 还原跨进程父 context
        Context extractedCtx = propagator.extract(Context.current(), headers, GETTER);
        Span span = tracer.spanBuilder("jfluxmq consume")
                .setParent(extractedCtx)
                .setSpanKind(SpanKind.CONSUMER)
                .setAttribute("messaging.system", "redis")
                .setAttribute("messaging.destination.name", topic)
                .setAttribute("messaging.message_id", msg.messageId())
                .startSpan();
        Scope scope = span.makeCurrent();
        return () -> {
            scope.close();
            span.end();
        };
    }
}
