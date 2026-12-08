package com.spring_kafka.spring_kafka.services;

import com.spring_kafka.spring_kafka.model.KafkaGroups;
import com.spring_kafka.spring_kafka.model.KafkaTopics;
import com.spring_kafka.spring_kafka.model.OrderCreatedEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class KafkaListeners {

    private final ReceivedMessageStore store;

    public KafkaListeners(ReceivedMessageStore store) {
        this.store = store;
    }

    @KafkaListener(
            id = "text-demo-listener",
            topics = KafkaTopics.TEXT_MESSAGES,
            groupId = KafkaGroups.TEXT_MESSAGES,
            containerFactory = "stringKafkaListenerContainerFactory")
    public void consumeText(ConsumerRecord<String, String> record) {
        store.addTextMessage(record);
    }

    @KafkaListener(
            id = "order-demo-listener",
            topics = KafkaTopics.ORDER_EVENTS,
            groupId = KafkaGroups.ORDER_EVENTS,
            containerFactory = "orderKafkaListenerContainerFactory")
    public void consumeOrder(OrderCreatedEvent event) {
        store.addOrderEvent(KafkaGroups.ORDER_EVENTS, event);
    }

    @KafkaListener(
            id = "fanout-a-listener",
            topics = KafkaTopics.ORDER_EVENTS,
            groupId = KafkaGroups.FAN_OUT_A,
            containerFactory = "orderKafkaListenerContainerFactory")
    public void consumeFanOutA(OrderCreatedEvent event) {
        store.addOrderEvent(KafkaGroups.FAN_OUT_A, event);
    }

    @KafkaListener(
            id = "fanout-b-listener",
            topics = KafkaTopics.ORDER_EVENTS,
            groupId = KafkaGroups.FAN_OUT_B,
            containerFactory = "orderKafkaListenerContainerFactory")
    public void consumeFanOutB(OrderCreatedEvent event) {
        store.addOrderEvent(KafkaGroups.FAN_OUT_B, event);
    }
}
