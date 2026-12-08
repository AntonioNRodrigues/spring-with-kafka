package com.spring_kafka.spring_kafka.services;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaConfigurationTest {

    private final ApplicationContextRunner contextRunner =
            new ApplicationContextRunner()
                    .withUserConfiguration(KafkaConfiguration.class)
                    .withPropertyValues("spring.kafka.bootstrap-servers=localhost:9092");

    @Test
    void configuresJsonProducerFactoryAndKafkaTemplate() {
        contextRunner.run(context -> {
            ProducerFactory<String, Object> producerFactory =
                    context.getBean("producerFactory", ProducerFactory.class);
            KafkaTemplate<String, Object> kafkaTemplate =
                    context.getBean("kafkaTemplate", KafkaTemplate.class);

            assertThat(producerFactory.getConfigurationProperties())
                    .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                    .containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                    .containsEntry(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class)
                    .containsEntry(JacksonJsonSerializer.ADD_TYPE_INFO_HEADERS, false);
            assertThat(kafkaTemplate.getProducerFactory()).isSameAs(producerFactory);
        });
    }

    @Test
    void configuresStringProducerFactoryAndKafkaTemplate() {
        contextRunner.run(context -> {
            ProducerFactory<String, String> producerFactory =
                    context.getBean("stringProducerFactory", ProducerFactory.class);
            KafkaTemplate<String, String> kafkaTemplate =
                    context.getBean("stringKafkaTemplate", KafkaTemplate.class);

            assertThat(producerFactory.getConfigurationProperties())
                    .containsEntry(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                    .containsEntry(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class)
                    .containsEntry(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            assertThat(kafkaTemplate.getProducerFactory()).isSameAs(producerFactory);
        });
    }

    @Test
    void configuresListenerContainerFactories() {
        contextRunner.run(context -> {
            ConsumerFactory<String, String> stringConsumerFactory =
                    context.getBean("stringConsumerFactory", ConsumerFactory.class);
            ConsumerFactory<String, Object> orderConsumerFactory =
                    context.getBean("orderConsumerFactory", ConsumerFactory.class);

            assertThat(stringConsumerFactory.getConfigurationProperties())
                    .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                    .containsEntry(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
                    .containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            assertThat(orderConsumerFactory.getConfigurationProperties())
                    .containsEntry(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")
                    .containsEntry(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class)
                    .containsEntry(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JacksonJsonDeserializer.class)
                    .containsEntry(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

            assertThat(context).hasBean("stringKafkaListenerContainerFactory");
            assertThat(context).hasBean("orderKafkaListenerContainerFactory");
            assertThat(context.getBean("stringKafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class))
                    .isNotNull();
            assertThat(context.getBean("orderKafkaListenerContainerFactory", ConcurrentKafkaListenerContainerFactory.class))
                    .isNotNull();
        });
    }
}
