package io.github.jfluxmq.samples.consumer;

import io.github.jfluxmq.core.annotation.JFluxMqListener;
import io.github.jfluxmq.core.message.JFluxMessage;
import io.github.jfluxmq.samples.model.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Demonstrates two listener styles on the same topic:
 *
 * <ul>
 *   <li>{@link #handleOrder} – receives the full {@link JFluxMessage} envelope
 *       with 3 concurrent threads and dedup enabled.</li>
 *   <li>{@link #handleOrderPayloadOnly} – receives only the deserialized
 *       {@link Order} (simpler signature).</li>
 * </ul>
 *
 * Both methods compete for messages from {@code order-queue} (load-balanced).
 * Remove one of them if you only need a single consumer style.
 */
@Component
public class OrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

    /**
     * Full-envelope listener: 3 concurrent threads, dedup on for 1 h,
     * up to 3 retries with 1 s back-off.
     */
    @JFluxMqListener(
            topic = "order-queue",
            concurrency = 3,
            dedupEnabled = true,
            dedupTtlSeconds = 3_600,
            retryTimes = 3,
            retryDelayMs = 1_000
    )
    public void handleOrder(JFluxMessage<Order> message) {
        Order order = message.payload();
        log.info("Received [envelope] messageId={} orderId={} product={} qty={} price={}",
                message.messageId(), order.orderId(), order.productName(),
                order.quantity(), order.price());

        // Simulate processing time
        simulateWork(80);

        log.info("Processed [envelope] orderId={}", order.orderId());
    }

    /**
     * Payload-only listener: single thread, no dedup.
     * Comment out or delete this method when running the full sample to avoid
     * competing with handleOrder on the same queue.
     */
    // @JFluxMqListener(topic = "order-queue")
    public void handleOrderPayloadOnly(Order order) {
        log.info("Received [payload-only] orderId={} product={}", order.orderId(), order.productName());
    }

    private void simulateWork(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
