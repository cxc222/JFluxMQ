package io.github.jfluxmq.samples.model;

import java.math.BigDecimal;
import java.time.LocalDateTime;

public record Order(
        String orderId,
        String productName,
        int quantity,
        BigDecimal price,
        LocalDateTime createdAt
) {}
