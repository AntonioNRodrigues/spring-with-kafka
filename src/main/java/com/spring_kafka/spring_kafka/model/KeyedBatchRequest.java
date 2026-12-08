package com.spring_kafka.spring_kafka.model;

import java.util.List;

public record KeyedBatchRequest(String key, List<String> values) {
}
