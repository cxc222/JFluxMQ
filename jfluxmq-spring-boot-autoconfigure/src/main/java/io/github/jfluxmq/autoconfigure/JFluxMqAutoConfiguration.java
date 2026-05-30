package io.github.jfluxmq.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.jfluxmq.core.JFluxMqTemplate;
import io.github.jfluxmq.core.consumer.JFluxMqListenerContainer;
import io.github.jfluxmq.core.dedup.DedupService;
import io.github.jfluxmq.core.dedup.RedisDedupService;
import io.github.jfluxmq.core.serializer.JacksonMessageSerializer;
import io.github.jfluxmq.core.serializer.MessageSerializer;
import io.github.jfluxmq.core.tracing.MicrometerJFluxMqTracer;
import io.github.jfluxmq.core.tracing.OpenTelemetryJFluxMqTracer;
import io.github.jfluxmq.core.tracing.JFluxMqTracer;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.redisson.api.RedissonClient;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * JFluxMq 自动装配入口。
 *
 * <p>底层队列已从 Redis List 升级为 Redis Streams + Consumer Group，
 * 支持 ACK 机制（at-least-once 语义）、PEL 自动重处理和延迟消息转移。
 *
 * <p>OpenTelemetry 追踪通过可选依赖激活：classpath 上有 {@code micrometer-tracing}
 * 且 Spring 上下文存在 {@link Tracer} + {@link Propagator} bean 时，自动注册
 * {@link MicrometerJFluxMqTracer}，否则使用无追踪的 NOOP 实现。
 */
@AutoConfiguration(afterName = "org.redisson.spring.starter.RedissonAutoConfigurationV2")
@ConditionalOnClass(RedissonClient.class)
@ConditionalOnBean(RedissonClient.class)
@ConditionalOnProperty(prefix = "jfluxmq", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(JFluxMqProperties.class)
public class JFluxMqAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(MessageSerializer.class)
    public MessageSerializer jFluxMqMessageSerializer(ObjectMapper objectMapper) {
        return new JacksonMessageSerializer(objectMapper);
    }

    @Bean
    @ConditionalOnMissingBean(DedupService.class)
    public DedupService jFluxMqDedupService(RedissonClient redissonClient,
                                            JFluxMqProperties props) {
        return new RedisDedupService(redissonClient, props.getKeyPrefix());
    }

    /**
     * 优先级 1（最高）：Spring Boot Actuator + micrometer-tracing 方式。
     * classpath 有 Tracer + Propagator 类 且 Spring 上下文注册了对应 bean 时激活。
     * 内部 @Configuration 比外部 @Bean 方法优先处理，保证先于后两级注册。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({Tracer.class, Propagator.class})
    static class MicrometerTracingConfiguration {

        @Bean
        @ConditionalOnMissingBean(JFluxMqTracer.class)
        @ConditionalOnBean({Tracer.class, Propagator.class})
        public JFluxMqTracer jFluxMqMicrometerTracer(Tracer tracer, Propagator propagator) {
            return new MicrometerJFluxMqTracer(tracer, propagator);
        }
    }

    /**
     * 优先级 2：opentelemetry-javaagent.jar 方式。
     * 仅当 micrometer-tracing 不在 classpath（即不走 Actuator 路径）但 OTel API 可见时激活。
     * javaagent 启动时会将 opentelemetry-api 注入到应用 classloader，此条件因此成立。
     * GlobalOpenTelemetry.get() 返回 agent 注入的全局实例；无 agent 时返回 NOOP。
     */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.opentelemetry.api.GlobalOpenTelemetry")
    @ConditionalOnMissingClass("io.micrometer.tracing.Tracer")
    static class OpenTelemetryTracingConfiguration {

        @Bean
        @ConditionalOnMissingBean(JFluxMqTracer.class)
        public JFluxMqTracer jFluxMqOpenTelemetryTracer() {
            return new OpenTelemetryJFluxMqTracer();
        }
    }

    /** 优先级 3（兜底）：无任何追踪依赖时使用零开销 NOOP。 */
    @Bean
    @ConditionalOnMissingBean(JFluxMqTracer.class)
    public JFluxMqTracer jFluxMqTracerNoop() {
        return JFluxMqTracer.NOOP;
    }

    @Bean
    @ConditionalOnMissingBean(JFluxMqTemplate.class)
    public JFluxMqTemplate jFluxMqTemplate(RedissonClient redissonClient,
                                           MessageSerializer serializer,
                                           JFluxMqProperties props,
                                           JFluxMqTracer jFluxMqTracer) {
        return new JFluxMqTemplate(redissonClient, serializer, props, jFluxMqTracer);
    }

    @Bean
    @ConditionalOnMissingBean(JFluxMqListenerContainer.class)
    public JFluxMqListenerContainer jFluxMqListenerContainer(
            RedissonClient redissonClient,
            JFluxMqTemplate jFluxMqTemplate,
            MessageSerializer serializer,
            DedupService dedupService,
            JFluxMqProperties props,
            ObjectMapper objectMapper,
            JFluxMqTracer jFluxMqTracer) {
        return new JFluxMqListenerContainer(redissonClient, jFluxMqTemplate, serializer,
                dedupService, props, objectMapper, jFluxMqTracer);
    }
}
