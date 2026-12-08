package com.spring_kafka.spring_kafka.services;

import com.spring_kafka.spring_kafka.model.KafkaTopics;
import com.spring_kafka.spring_kafka.model.KeyedBatchRequest;
import com.spring_kafka.spring_kafka.model.OrderCreatedEvent;
import com.spring_kafka.spring_kafka.model.OrderRequest;
import com.spring_kafka.spring_kafka.model.PublishResponse;
import com.spring_kafka.spring_kafka.model.TextMessageRequest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;

@Service
public class KafkaPublisherService {

    private final KafkaTemplate<String, String> stringKafkaTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public KafkaPublisherService(
            KafkaTemplate<String, String> stringKafkaTemplate,
            KafkaTemplate<String, Object> kafkaTemplate) {
        this.stringKafkaTemplate = stringKafkaTemplate;
        this.kafkaTemplate = kafkaTemplate;
    }

    public PublishResponse sendText(TextMessageRequest request) {
        stringKafkaTemplate.send(KafkaTopics.TEXT_MESSAGES, request.key(), request.value());
        return new PublishResponse(KafkaTopics.TEXT_MESSAGES, request.key(), "queued");
    }

    public PublishResponse sendOrder(OrderRequest request) {
        OrderCreatedEvent event = new OrderCreatedEvent(
                request.orderId(),
                request.customerEmail(),
                request.amount(),
                Instant.now());

        kafkaTemplate.send(KafkaTopics.ORDER_EVENTS, request.orderId(), event);
        return new PublishResponse(KafkaTopics.ORDER_EVENTS, request.orderId(), "queued");
    }

    public PublishResponse sendKeyedBatch(KeyedBatchRequest request) {
        request.values().forEach(value ->
                stringKafkaTemplate.send(KafkaTopics.TEXT_MESSAGES, request.key(), value));

        return new PublishResponse(
                KafkaTopics.TEXT_MESSAGES,
                request.key(),
                "queued " + request.values().size() + " messages");
    }
}
