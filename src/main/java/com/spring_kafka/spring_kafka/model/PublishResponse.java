package com.spring_kafka.spring_kafka.model;

public record PublishResponse(String topic, String key, String status) {
}
