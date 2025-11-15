package com.example.ws.product.configuration;

import com.example.ws.product.event.ProductCreatedEvent;
import com.example.ws.product.exception.NoRetryableException;
import com.example.ws.product.exception.RetryableException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;
import org.springframework.web.client.HttpServerErrorException;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConsumingConfiguration {


    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.consumer.group-id}")
    private String groupId;

    @Value("${spring.kafka.consumer.key-deserializer}")
    private String keyDeserializer;

    @Value("${spring.kafka.consumer.value-deserializer}")
    private String valueDeserializer;

    /*@Value("${spring.kafka.consumer.properties.spring.deserializer.value.delegate.class}")
    private String valueDelegateClass;*/


    @Value("${spring.kafka.consumer.properties.retry.backoff.ms}")
    private int retryBackoffMs;

    @Value("${spring.kafka.consumer.properties.reconnect.backoff.ms}")
    private int reconnectBackoffMs;

    @Value("${spring.kafka.consumer.properties.reconnect.backoff.max.ms}")
    private int reconnectBackoffMaxMs;

  /*  @Value("${spring.json.trusted.packages}")
    private String trustPackage;*/


    @Bean
    public ConsumerFactory<String, ProductCreatedEvent> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, keyDeserializer);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, valueDeserializer);
        config.put(ConsumerConfig.RETRY_BACKOFF_MS_CONFIG, retryBackoffMs);
        config.put(ConsumerConfig.RECONNECT_BACKOFF_MS_CONFIG, reconnectBackoffMs);
        config.put(ConsumerConfig.RECONNECT_BACKOFF_MAX_MS_CONFIG, reconnectBackoffMaxMs);
        // ErrorHandlingDeserializer delegate
       /* config.put("spring.deserializer.value.delegate.class", valueDelegateClass);*/
        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, valueDeserializer);
       /* config.put(JacksonJsonDeserializer.TRUSTED_PACKAGES,trustPackage);*/
        return new DefaultKafkaConsumerFactory<>(config);
    }


    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, ProductCreatedEvent> kafkaListenerContainerFactory(ConsumerFactory<String,ProductCreatedEvent> consumerFactory, KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate){
        ConcurrentKafkaListenerContainerFactory<String, ProductCreatedEvent> factory = new ConcurrentKafkaListenerContainerFactory<>();
        DefaultErrorHandler defaultErrorHandler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafkaTemplate),new FixedBackOff(5000,3));
        defaultErrorHandler.addNotRetryableExceptions(NoRetryableException.class, HttpServerErrorException.class);//THINK ABOUT
        defaultErrorHandler.addRetryableExceptions(RetryableException.class,HttpServerErrorException.class);
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(defaultErrorHandler);
        return factory;
    }




}
