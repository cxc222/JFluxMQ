package io.github.jfluxmq.test;

import io.github.jfluxmq.core.JFluxMqTemplate;
import io.github.jfluxmq.test.autoconfigure.JFluxMqTestAutoConfiguration;
import io.github.jfluxmq.test.mock.MockJFluxMqTemplate;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.junit.jupiter.SpringExtension;

import java.lang.annotation.*;

/**
 * 测试注解，将真实的 {@link JFluxMqTemplate} 替换为内存实现
 * {@link MockJFluxMqTemplate}，并禁止消费者线程启动，
 * 使单元测试 / 集成测试无需本地 Redis 即可运行。
 *
 * <pre>{@code
 * @SpringBootTest
 * @JFluxMqTest
 * class OrderServiceTest {
 *
 *     @Autowired MockJFluxMqTemplate mockTemplate;
 *
 *     @BeforeEach void setUp() { mockTemplate.reset(); }
 *
 *     @Test
 *     void shouldEnqueueOrder() {
 *         orderService.place(new Order(...));
 *         mockTemplate.assertSent("order-queue");
 *     }
 * }
 * }</pre>
 */
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Inherited
@ExtendWith(SpringExtension.class)
@Import(JFluxMqTestAutoConfiguration.class)
public @interface JFluxMqTest {
}
