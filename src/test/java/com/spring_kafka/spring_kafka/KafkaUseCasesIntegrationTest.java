package com.spring_kafka.spring_kafka;

import com.spring_kafka.spring_kafka.model.KafkaGroups;
import com.spring_kafka.spring_kafka.model.KafkaTopics;
import com.spring_kafka.spring_kafka.model.ReceivedTextMessage;
import com.spring_kafka.spring_kafka.services.ReceivedMessageStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "spring.docker.compose.enabled=false",
        "spring.datasource.url=jdbc:h2:mem:kafka-use-cases;DB_CLOSE_DELAY=-1",
        "spring.datasource.driver-class-name=org.h2.Driver",
        "spring.datasource.username=sa",
        "spring.datasource.password=",
        "spring.jpa.hibernate.ddl-auto=none"
})
@AutoConfigureMockMvc
@EmbeddedKafka(
        partitions = 6,
        topics = {KafkaTopics.TEXT_MESSAGES, KafkaTopics.ORDER_EVENTS},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class KafkaUseCasesIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ReceivedMessageStore store;

    @BeforeEach
    void clearStore() {
        store.clear();
    }

    @Test
    void publishesAndConsumesPlainText() throws Exception {
        String value = "hello-" + UUID.randomUUID();

        mockMvc.perform(post("/api/kafka/text")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"key\":\"text-demo\",\"value\":\"" + value + "\"}"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.topic").value(KafkaTopics.TEXT_MESSAGES))
                .andExpect(jsonPath("$.key").value("text-demo"));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(store.textMessages()).anySatisfy(message -> {
                    assertThat(message.key()).isEqualTo("text-demo");
                    assertThat(message.value()).isEqualTo(value);
                    assertThat(message.partition()).isGreaterThanOrEqualTo(0);
                    assertThat(message.offset()).isGreaterThanOrEqualTo(0);
                }));
    }

    @Test
    void publishesAndDeserializesJsonOrderEvent() throws Exception {
        String orderId = "order-" + UUID.randomUUID();

        mockMvc.perform(post("/api/kafka/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "orderId": "%s",
                                  "customerEmail": "buyer@example.com",
                                  "amount": 49.99
                                }
                                """.formatted(orderId)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.topic").value(KafkaTopics.ORDER_EVENTS))
                .andExpect(jsonPath("$.key").value(orderId));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(store.orderEvents()).anySatisfy(record -> {
                    assertThat(record.group()).isEqualTo(KafkaGroups.ORDER_EVENTS);
                    assertThat(record.event().orderId()).isEqualTo(orderId);
                    assertThat(record.event().customerEmail()).isEqualTo("buyer@example.com");
                    assertThat(record.event().amount()).isEqualByComparingTo("49.99");
                    assertThat(record.event().createdAt()).isNotNull();
                }));
    }

    @Test
    void fansOutSameEventToIndependentConsumerGroups() throws Exception {
        String orderId = "fanout-" + UUID.randomUUID();

        mockMvc.perform(post("/api/kafka/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "orderId": "%s",
                                  "customerEmail": "fanout@example.com",
                                  "amount": 10
                                }
                                """.formatted(orderId)))
                .andExpect(status().isAccepted());

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
            List<String> groups = store.orderEvents().stream()
                    .filter(record -> orderId.equals(record.event().orderId()))
                    .map(record -> record.group())
                    .toList();
            assertThat(groups).contains(KafkaGroups.FAN_OUT_A, KafkaGroups.FAN_OUT_B);
        });

        mockMvc.perform(get("/api/kafka/fan-out"))
                .andExpect(status().isOk());
    }

    @Test
    void keepsMessagesWithTheSameKeyInOnePartitionAndPreservesOrder() throws Exception {
        String key = "customer-" + UUID.randomUUID();

        mockMvc.perform(post("/api/kafka/partitioned")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {
                                  "key": "%s",
                                  "values": ["created", "paid", "shipped"]
                                }
                                """.formatted(key)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status").value("queued 3 messages"));

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(store.textMessages().stream()
                        .filter(message -> key.equals(message.key()))
                        .count()).isEqualTo(3));

        List<ReceivedTextMessage> messages = store.textMessages().stream()
                .filter(message -> key.equals(message.key()))
                .sorted(Comparator.comparingLong(ReceivedTextMessage::offset))
                .toList();

        assertThat(messages).extracting(ReceivedTextMessage::value)
                .containsExactly("created", "paid", "shipped");
        assertThat(messages).extracting(ReceivedTextMessage::partition)
                .containsOnly(messages.get(0).partition());
        assertThat(messages).extracting(ReceivedTextMessage::offset)
                .isSorted();
    }
}
