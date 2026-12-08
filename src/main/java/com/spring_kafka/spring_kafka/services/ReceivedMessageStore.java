package com.spring_kafka.spring_kafka.services;

import com.spring_kafka.spring_kafka.model.OrderCreatedEvent;
import com.spring_kafka.spring_kafka.model.ReceivedOrderEvent;
import com.spring_kafka.spring_kafka.model.ReceivedTextMessage;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

@Component
public class ReceivedMessageStore {

    private final ConcurrentLinkedQueue<ReceivedTextMessage> textMessages = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<ReceivedOrderEvent> orderEvents = new ConcurrentLinkedQueue<>();

    public void addTextMessage(ConsumerRecord<String, String> record) {
        textMessages.add(new ReceivedTextMessage(
                record.key(),
                record.value(),
                record.partition(),
                record.offset(),
                Instant.now()));
    }

    public void addOrderEvent(String group, OrderCreatedEvent event) {
        orderEvents.add(new ReceivedOrderEvent(group, event, Instant.now()));
    }

    public List<ReceivedTextMessage> textMessages() {
        return List.copyOf(textMessages);
    }

    public List<ReceivedOrderEvent> orderEvents() {
        return List.copyOf(orderEvents);
    }

    public void clear() {
        textMessages.clear();
        orderEvents.clear();
    }
}
