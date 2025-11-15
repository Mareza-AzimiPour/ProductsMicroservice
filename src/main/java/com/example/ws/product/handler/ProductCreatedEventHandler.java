package com.example.ws.product.handler;

import com.example.ws.product.event.ProductCreatedEvent;
import com.example.ws.product.exception.NoRetryableException;
import com.example.ws.product.exception.RetryableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

@Component
@KafkaListener(topics = "mareza", groupId = "${spring.kafka.consumer.group-id}")
public class ProductCreatedEventHandler {


    /*@Autowired
    private RestTemplate restTemplate;*/
    private final Logger logger = LoggerFactory.getLogger(this.getClass());


    @KafkaHandler
    public void handle(ProductCreatedEvent productCreatedEvent) {
        try {
            ///for NO retry
            /* if(true) throw new NoRetryableException("An error took place.NO need to consume this message again");*/
            logger.info("my event message title:{}", productCreatedEvent.getTitle());
            /*String request = "http://localhost:8080/products/";
            ResponseEntity<String> responseEntity = restTemplate.exchange(request, HttpMethod.GET, null, String.class);
            if (responseEntity.getStatusCode().is2xxSuccessful()) {
                logger.info("Received response from a remote service:{}", responseEntity.getBody());
            }*/
        } catch (ResourceAccessException e) {
            /// /for retry
            logger.error(e.getMessage(), e.getCause());
            throw new RetryableException(e.getMessage(),e.getCause());
        }catch (HttpServerErrorException e){
            logger.error(e.getMessage(), e);
            throw new NoRetryableException(e.getMessage(),e.getCause());
        }catch (Exception e){
            logger.error(e.getMessage(), e.getCause());
        }


    }
}