package io.github.jfluxmq.test.mock;

import io.github.jfluxmq.core.JFluxMqTemplate;
import io.github.jfluxmq.core.message.Priority;
import io.github.jfluxmq.core.message.JFluxMessage;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * 用于测试的内存版 {@link JFluxMqTemplate}，不依赖 Redis。
 *
 * <p>消息按 {@code topic + priority} 分别捕获，可通过
 * {@link #getMessages(String)} 获取某 topic 全部优先级的消息，
 * 或通过 {@link #getMessages(String, Priority)} 精确查询某优先级的消息。
 *
 * <pre>{@code
 * @SpringBootTest
 * @JFluxMqTest
 * class OrderServiceTest {
 *
 *     @Autowired MockJFluxMqTemplate mockTemplate;
 *
 *     @BeforeEach void reset() { mockTemplate.reset(); }
 *
 *     @Test
 *     void placeOrder_shouldEnqueue() {
 *         orderService.placeOrder(order);
 *         mockTemplate.assertSent("order-queue");
 *         mockTemplate.assertSent("order-queue", Priority.HIGH);
 *     }
 * }
 * }</pre>
 */
public class MockJFluxMqTemplate extends JFluxMqTemplate {

    /** key = buildPriorityKey(topic, priority)，value = 捕获的消息列表。 */
    private final Map<String, List<JFluxMessage<?>>> captured = new ConcurrentHashMap<>();

    public MockJFluxMqTemplate() {
        super(null, null, "");
    }

    // -------------------------------------------------------------------------
    // 覆盖所有发送方法
    // -------------------------------------------------------------------------

    @Override
    public <T> String send(String topic, T payload) {
        return capture(topic, Priority.NORMAL, JFluxMessage.of(topic, payload));
    }

    @Override
    public <T> String send(String topic, T payload, Priority priority) {
        return capture(topic, priority, JFluxMessage.of(topic, payload));
    }

    @Override
    public <T> String send(String topic, T payload, String messageId) {
        return capture(topic, Priority.NORMAL, JFluxMessage.of(messageId, topic, payload));
    }

    @Override
    public <T> String send(String topic, T payload, String messageId, Priority priority) {
        return capture(topic, priority, JFluxMessage.of(messageId, topic, payload));
    }

    @Override
    public <T> String send(String topic, T payload, Map<String, String> headers) {
        return capture(topic, Priority.NORMAL, JFluxMessage.of(topic, payload, headers));
    }

    @Override
    public <T> String send(String topic, T payload, Map<String, String> headers, Priority priority) {
        return capture(topic, priority, JFluxMessage.of(topic, payload, headers));
    }

    @Override
    public <T> String sendDelayed(String topic, T payload, long delay, TimeUnit unit) {
        return capture(topic, Priority.NORMAL, JFluxMessage.of(topic, payload));
    }

    @Override
    public <T> String sendDelayed(String topic, T payload, long delay, TimeUnit unit, Priority priority) {
        return capture(topic, priority, JFluxMessage.of(topic, payload));
    }

    // -------------------------------------------------------------------------
    // 查询 API
    // -------------------------------------------------------------------------

    /**
     * 获取指定 topic 所有优先级的消息（按 HIGH → NORMAL → LOW 顺序合并）。
     */
    public List<JFluxMessage<?>> getMessages(String topic) {
        List<JFluxMessage<?>> all = new ArrayList<>();
        for (Priority p : Priority.ORDERED) {
            all.addAll(getByKey(buildPriorityKey(topic, p)));
        }
        return Collections.unmodifiableList(all);
    }

    /** 获取指定 topic + 指定优先级的消息。 */
    public List<JFluxMessage<?>> getMessages(String topic, Priority priority) {
        return getByKey(buildPriorityKey(topic, priority));
    }

    /** 获取所有捕获记录（key = priority key）。 */
    public Map<String, List<JFluxMessage<?>>> getAllMessages() {
        return Collections.unmodifiableMap(captured);
    }

    // -------------------------------------------------------------------------
    // 断言工具
    // -------------------------------------------------------------------------

    /** 断言 topic 上至少有一条消息（任意优先级）。 */
    public void assertSent(String topic) {
        if (getMessages(topic).isEmpty()) {
            throw new AssertionError(
                    "期望 topic '" + topic + "' 上至少有一条消息，但实际为空");
        }
    }

    /** 断言 topic + 指定优先级上至少有一条消息。 */
    public void assertSent(String topic, Priority priority) {
        if (getMessages(topic, priority).isEmpty()) {
            throw new AssertionError(
                    "期望 topic '" + topic + "' 优先级 " + priority + " 上至少有一条消息，但实际为空");
        }
    }

    /** 断言 topic 上（任意优先级合计）消息数量等于 count。 */
    public void assertSentCount(String topic, int count) {
        int actual = getMessages(topic).size();
        if (actual != count) {
            throw new AssertionError(
                    "期望 topic '" + topic + "' 共 " + count + " 条消息，实际为 " + actual);
        }
    }

    /** 清空所有捕获记录，建议在 {@code @BeforeEach} 中调用。 */
    public void reset() {
        captured.clear();
    }

    // -------------------------------------------------------------------------
    // 内部工具
    // -------------------------------------------------------------------------

    private <T> String capture(String topic, Priority priority, JFluxMessage<T> msg) {
        captured.computeIfAbsent(buildPriorityKey(topic, priority),
                        k -> Collections.synchronizedList(new ArrayList<>()))
                .add(msg);
        return msg.messageId();
    }

    private List<JFluxMessage<?>> getByKey(String key) {
        List<JFluxMessage<?>> list = captured.get(key);
        return list == null ? List.of() : List.copyOf(list);
    }

    private String buildPriorityKey(String topic, Priority priority) {
        return priority == Priority.NORMAL ? topic : topic + ":" + priority.name();
    }

    @Override
    public String buildKey(String topic, Priority priority) {
        return buildPriorityKey(topic, priority);
    }

    @Override
    public String buildKey(String topic) {
        return topic;
    }
}
