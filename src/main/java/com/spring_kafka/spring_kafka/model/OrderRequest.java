package com.spring_kafka.spring_kafka.model;

import java.math.BigDecimal;

public record OrderRequest(String orderId, String customerEmail, BigDecimal amount) {
}
