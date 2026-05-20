package io.github.jfluxmq.samples.producer;

import io.github.jfluxmq.core.JFluxMqTemplate;
import io.github.jfluxmq.core.message.Priority;
import io.github.jfluxmq.samples.model.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);
    private static final String TOPIC = "order-queue";

    private final JFluxMqTemplate jFluxMqTemplate;

    public OrderProducer(JFluxMqTemplate jFluxMqTemplate) {
        this.jFluxMqTemplate = jFluxMqTemplate;
    }

    /** 普通订单，默认 NORMAL 优先级，每 5 秒发送一次。 */
    @Scheduled(fixedDelay = 5_000)
    public void sendNormalOrder() {
        Order order = randomOrder("NORMAL");
        String messageId = jFluxMqTemplate.send(TOPIC, order);
        log.info("[NORMAL] 订单入队 messageId={} orderId={}", messageId, order.orderId());
    }

    /** 高优先级订单（如闪购、VIP），优先于普通订单被消费，每 8 秒发送一次。 */
    @Scheduled(fixedDelay = 8_000, initialDelay = 2_000)
    public void sendHighPriorityOrder() {
        Order order = randomOrder("VIP");
        String messageId = jFluxMqTemplate.send(TOPIC, order, Priority.HIGH);
        log.info("[HIGH  ] 高优订单入队 messageId={} orderId={}", messageId, order.orderId());
    }

    /** 低优先级订单（如批量补单），只在高/普通队列空闲时消费，每 12 秒发送一次。 */
    @Scheduled(fixedDelay = 12_000, initialDelay = 4_000)
    public void sendLowPriorityOrder() {
        Order order = randomOrder("BATCH");
        String messageId = jFluxMqTemplate.send(TOPIC, order, Priority.LOW);
        log.info("[LOW   ] 批量订单入队 messageId={} orderId={}", messageId, order.orderId());
    }

    /** 携带头信息 + 高优先级：紧急补货订单。 */
    @Scheduled(fixedDelay = 20_000, initialDelay = 6_000)
    public void sendUrgentOrderWithHeaders() {
        Order order = randomOrder("URGENT");
        jFluxMqTemplate.send(TOPIC, order, Map.of("source", "manual", "operator", "admin"), Priority.HIGH);
        log.info("[HIGH  ] 紧急补货订单入队 orderId={}", order.orderId());
    }

    /** 幂等发送 + NORMAL 优先级：使用业务 ID 作为 messageId 避免重复投递。 */
    @Scheduled(fixedDelay = 15_000, initialDelay = 3_000)
    public void sendIdempotentOrder() {
        Order order = randomOrder("IDEM");
        String deterministicId = "order-" + order.orderId();
        jFluxMqTemplate.send(TOPIC, order, deterministicId);
        log.info("[NORMAL] 幂等订单入队 messageId={}", deterministicId);
    }

    /**
     * 延迟 10 秒后投递，HIGH 优先级（投递后立即优先消费）。
     *
     * <p>实现机制：消息先由 Redisson {@code RDelayedQueue} 写入辅助 delay buffer
     * （Redis key = {@code jfluxmq:order-queue:HIGH:delay}），
     * 由 {@code DelayTransferTask} 每 500ms 将到期消息 RPOP 后 XADD 到对应 Stream，
     * 从而进入 Consumer Group 正常消费流程。
     */
    @Scheduled(fixedDelay = 30_000, initialDelay = 10_000)
    public void sendDelayedHighOrder() {
        Order order = randomOrder("DELAY-VIP");
        String messageId = jFluxMqTemplate.sendDelayed(TOPIC, order, 10, TimeUnit.SECONDS, Priority.HIGH);
        log.info("[HIGH  ] 延迟高优订单入队 messageId={} (经 delay buffer，~10s 后进入 Stream)", messageId);
    }

    private Order randomOrder(String prefix) {
        return new Order(
                prefix + "-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                "商品-" + (int) (Math.random() * 100),
                (int) (Math.random() * 9) + 1,
                BigDecimal.valueOf(Math.random() * 999 + 1).setScale(2, RoundingMode.HALF_UP),
                LocalDateTime.now()
        );
    }
}
