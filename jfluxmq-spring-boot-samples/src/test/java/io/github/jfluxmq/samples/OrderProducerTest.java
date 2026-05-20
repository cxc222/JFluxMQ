package io.github.jfluxmq.samples;

import io.github.jfluxmq.core.message.Priority;
import io.github.jfluxmq.samples.model.Order;
import io.github.jfluxmq.samples.producer.OrderProducer;
import io.github.jfluxmq.test.JFluxMqTest;
import io.github.jfluxmq.test.mock.MockJFluxMqTemplate;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@JFluxMqTest
class OrderProducerTest {

    @Autowired
    private OrderProducer orderProducer;

    @Autowired
    private MockJFluxMqTemplate mockTemplate;

    @BeforeEach
    void reset() {
        mockTemplate.reset();
    }

    @Test
    void sendNormalOrder_capturesNormalPriority() {
        orderProducer.sendNormalOrder();

        mockTemplate.assertSent("order-queue");
        mockTemplate.assertSent("order-queue", Priority.NORMAL);

        var msg = mockTemplate.getMessages("order-queue", Priority.NORMAL).get(0);
        assertThat(msg.payload()).isInstanceOf(Order.class);
        assertThat(msg.topic()).isEqualTo("order-queue");
    }

    @Test
    void sendHighPriorityOrder_capturesHighPriority() {
        orderProducer.sendHighPriorityOrder();

        mockTemplate.assertSent("order-queue", Priority.HIGH);
        // NORMAL 队列应为空
        assertThat(mockTemplate.getMessages("order-queue", Priority.NORMAL)).isEmpty();
        assertThat(mockTemplate.getMessages("order-queue", Priority.LOW)).isEmpty();
    }

    @Test
    void sendLowPriorityOrder_capturesLowPriority() {
        orderProducer.sendLowPriorityOrder();

        mockTemplate.assertSent("order-queue", Priority.LOW);
        assertThat(mockTemplate.getMessages("order-queue", Priority.HIGH)).isEmpty();
    }

    @Test
    void mixedPriority_getMessages_returnsAllOrders() {
        orderProducer.sendNormalOrder();
        orderProducer.sendHighPriorityOrder();
        orderProducer.sendLowPriorityOrder();

        // getMessages(topic) 合并三个优先级队列
        mockTemplate.assertSentCount("order-queue", 3);
    }

    @Test
    void sendIdempotentOrder_usesDeterministicMessageId() {
        orderProducer.sendIdempotentOrder();

        var messages = mockTemplate.getMessages("order-queue", Priority.NORMAL);
        assertThat(messages).hasSize(1);
        assertThat(messages.get(0).messageId()).startsWith("order-");
    }
}
