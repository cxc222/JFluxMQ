package io.github.jfluxmq.core.consumer;

import io.github.jfluxmq.core.annotation.JFluxMqListener;
import io.github.jfluxmq.core.message.JFluxMessage;
import org.springframework.core.ResolvableType;

import java.lang.reflect.Method;

/**
 * Resolved metadata for a single {@link JFluxMqListener}-annotated method.
 *
 * <p>Determines at construction time whether the method expects a full
 * {@link JFluxMessage} envelope or just the raw payload, and resolves the
 * concrete payload {@link Class} for Jackson deserialization.
 */
public class JFluxMqListenerEndpoint {

    private final Object bean;
    private final Method method;
    private final JFluxMqListener annotation;
    private final Class<?> payloadType;
    private final boolean usesJFluxMessage;

    public JFluxMqListenerEndpoint(Object bean, Method method, JFluxMqListener annotation) {
        this.bean = bean;
        this.method = method;
        this.annotation = annotation;

        var params = method.getParameters();
        if (params.length != 1) {
            throw new IllegalStateException(
                    "@JFluxMqListener method must have exactly one parameter: " + method.toGenericString());
        }

        Class<?> paramType = params[0].getType();
        if (JFluxMessage.class.isAssignableFrom(paramType)) {
            this.usesJFluxMessage = true;
            // Extract T from JFluxMessage<T>
            ResolvableType rt = ResolvableType.forMethodParameter(method, 0);
            this.payloadType = rt.getGeneric(0).resolve(Object.class);
        } else {
            this.usesJFluxMessage = false;
            this.payloadType = paramType;
        }
    }

    public Object getBean() { return bean; }
    public Method getMethod() { return method; }
    public JFluxMqListener getAnnotation() { return annotation; }
    public Class<?> getPayloadType() { return payloadType; }
    public boolean isUsesJFluxMessage() { return usesJFluxMessage; }

    public String getTopic() { return annotation.topic(); }
    public int getConcurrency() { return annotation.concurrency(); }
    public boolean isDedupEnabled() { return annotation.dedupEnabled(); }
    public long getDedupTtlSeconds() { return annotation.dedupTtlSeconds(); }
    public int getRetryTimes() { return annotation.retryTimes(); }
    public long getRetryDelayMs() { return annotation.retryDelayMs(); }

    @Override
    public String toString() {
        return bean.getClass().getSimpleName() + "#" + method.getName() + "@" + annotation.topic();
    }
}
