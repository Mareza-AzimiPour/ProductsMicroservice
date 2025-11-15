package com.example.ws.product.configuration;

import com.example.ws.product.event.ProductCreatedEvent;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfiguration {

    @Value("${spring.kafka.bootstrap-servers}")
    private String boostrapServer;

    @Value("${spring.kafka.producer.acks}")
    private String acks;

    @Value("${spring.kafka.producer.retries}")
    private Integer retries;

    @Value("${spring.kafka.producer.properties.delivery-timeout-ms}")
    private Integer deliveryTimeoutMs;

    @Value("${spring.kafka.producer.properties.linger-ms}")
    private Integer lingerMs;

    @Value("${spring.kafka.producer.batch-size}")
    private Integer batchSize;

    @Value("${spring.kafka.producer.buffer-memory}")
    private Long bufferMemory;

    @Value("${spring.kafka.producer.properties.retry.backoff.ms}")
    private Integer retryBackoffMs;

    @Value("${spring.kafka.producer.properties.reconnect.backoff.ms}")
    private Integer reconnectBackoffMs;

    @Value("${spring.kafka.producer.key-serializer}")
    private String keySerilized;

    @Value("${spring.kafka.producer.value-serializer}")
    private String valueSerilized;

    Map<String, Object> producerConfig(){
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,boostrapServer);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,keySerilized);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,valueSerilized);
        config.put(ProducerConfig.ACKS_CONFIG, acks);
        config.put(ProducerConfig.RETRIES_CONFIG, retries);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeoutMs);
        config.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, batchSize);
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, bufferMemory);
        config.put(ProducerConfig.RECONNECT_BACKOFF_MS_CONFIG, reconnectBackoffMs);
        config.put(ProducerConfig.RETRY_BACKOFF_MAX_MS_CONFIG, retryBackoffMs);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);//prevent duplicate message
        return config;
    }

    @Bean
    ProducerFactory<String, ProductCreatedEvent> producerFactory(){
        return new DefaultKafkaProducerFactory<>(producerConfig());
    }

    @Bean
    KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate(){
        return new KafkaTemplate<>(producerFactory());
    }

    @Bean
    NewTopic createNewTopic(){
        return TopicBuilder.name("mareza")
                .partitions(3)
                .replicas(1)
               /* .configs(Map.of("min.insync.replicas","2"))*/
                .build();
    }

}
