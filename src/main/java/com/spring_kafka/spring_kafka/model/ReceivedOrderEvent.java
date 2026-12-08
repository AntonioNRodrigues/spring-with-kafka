package com.spring_kafka.spring_kafka.model;

import java.time.Instant;

public record ReceivedOrderEvent(
        String group,
        OrderCreatedEvent event,
        Instant receivedAt) {
}
