package com.spring_kafka.spring_kafka.resources;

import com.spring_kafka.spring_kafka.model.KafkaGroups;
import com.spring_kafka.spring_kafka.model.KeyedBatchRequest;
import com.spring_kafka.spring_kafka.model.OrderRequest;
import com.spring_kafka.spring_kafka.model.PublishResponse;
import com.spring_kafka.spring_kafka.model.ReceivedOrderEvent;
import com.spring_kafka.spring_kafka.model.ReceivedTextMessage;
import com.spring_kafka.spring_kafka.model.TextMessageRequest;
import com.spring_kafka.spring_kafka.services.KafkaPublisherService;
import com.spring_kafka.spring_kafka.services.ReceivedMessageStore;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/kafka")
public class KafkaDemoController {

    private final KafkaPublisherService publisher;
    private final ReceivedMessageStore store;

    public KafkaDemoController(KafkaPublisherService publisher, ReceivedMessageStore store) {
        this.publisher = publisher;
        this.store = store;
    }

    @PostMapping("/text")
    public ResponseEntity<PublishResponse> publishText(@RequestBody TextMessageRequest request) {
        return ResponseEntity.accepted().body(publisher.sendText(request));
    }

    @GetMapping("/text")
    public List<ReceivedTextMessage> textMessages() {
        return store.textMessages();
    }

    @PostMapping("/orders")
    public ResponseEntity<PublishResponse> publishOrder(@RequestBody OrderRequest request) {
        return ResponseEntity.accepted().body(publisher.sendOrder(request));
    }

    @GetMapping("/orders")
    public List<ReceivedOrderEvent> orderEvents() {
        return store.orderEvents();
    }

    @PostMapping("/partitioned")
    public ResponseEntity<PublishResponse> publishKeyedBatch(@RequestBody KeyedBatchRequest request) {
        return ResponseEntity.accepted().body(publisher.sendKeyedBatch(request));
    }

    @GetMapping("/fan-out")
    public List<ReceivedOrderEvent> fanOutEvents() {
        return store.orderEvents().stream()
                .filter(event -> KafkaGroups.FAN_OUT_A.equals(event.group())
                        || KafkaGroups.FAN_OUT_B.equals(event.group()))
                .toList();
    }
}
