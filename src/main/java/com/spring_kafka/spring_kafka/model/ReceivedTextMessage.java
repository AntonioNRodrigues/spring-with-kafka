package com.spring_kafka.spring_kafka.model;

import java.time.Instant;

public record ReceivedTextMessage(
        String key,
        String value,
        int partition,
        long offset,
        Instant receivedAt) {
}
