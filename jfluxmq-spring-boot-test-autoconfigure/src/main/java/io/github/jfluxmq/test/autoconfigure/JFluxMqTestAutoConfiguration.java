package io.github.jfluxmq.test.autoconfigure;

import io.github.jfluxmq.core.JFluxMqTemplate;
import io.github.jfluxmq.core.consumer.JFluxMqListenerContainer;
import io.github.jfluxmq.test.JFluxMqTest;
import io.github.jfluxmq.test.mock.MockJFluxMqTemplate;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

/**
 * Test auto-configuration that substitutes production beans with test doubles.
 *
 * <ul>
 *   <li>{@link JFluxMqTemplate} → {@link MockJFluxMqTemplate} (in-memory, no Redis)</li>
 *   <li>{@link JFluxMqListenerContainer} is <em>not</em> registered, so no consumer
 *       threads are started during tests.</li>
 * </ul>
 *
 * <p>Activated automatically when included via {@link JFluxMqTest}
 * or explicitly via {@code @Import(JFluxMqTestAutoConfiguration.class)}.
 */
@TestConfiguration
public class JFluxMqTestAutoConfiguration {

    @Bean
    @Primary
    public MockJFluxMqTemplate jFluxMqTemplate() {
        return new MockJFluxMqTemplate();
    }
}
