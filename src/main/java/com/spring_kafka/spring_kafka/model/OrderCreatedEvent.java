package com.spring_kafka.spring_kafka.model;

import java.math.BigDecimal;
import java.time.Instant;

public record OrderCreatedEvent(
        String orderId,
        String customerEmail,
        BigDecimal amount,
        Instant createdAt) {
}
