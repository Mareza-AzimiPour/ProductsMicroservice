package com.example.ws.product.service;

import com.example.ws.product.controller.CreateProductResModel;
import com.example.ws.product.event.ProductCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import java.util.UUID;


@Service
public class ProductServicImp implements ProductService{

    @Autowired
    private KafkaTemplate<String,ProductCreatedEvent> kafkaTemplate;
    Logger logger = LoggerFactory.getLogger(this.getClass());

    /*@Override
    public String createProduct(CreateProductResModel product) {
        String productId= UUID.randomUUID().toString();
        //TODO :persist in database
        ProductCreatedEvent event=new ProductCreatedEvent(productId,product.getTitle(),product.getPrice(), product.getQuantity());
        *//*kafkaTemplate.send("mareza",productId,event);*//*
        //ASYNC
        *//*CompletableFuture.runAsync(()->{kafkaTemplate.send("mareza",productId,event);});*//*

        CompletableFuture<SendResult<String,ProductCreatedEvent>> future=kafkaTemplate.send("mareza",productId,event);
        future.whenComplete((r,e)->{
            if(e!=null){
              logger.error("error in product send:"+ e.getMessage());
            }else {
              logger.info("product send success"+r.getRecordMetadata());
            }
        });
        future.join();//make the sync
         logger.info("product send success"+productId);
        return productId;
    }*/

    //SYNC///
    @Override
    public String createProduct(CreateProductResModel product) throws Exception {
        try {
            String productId= UUID.randomUUID().toString();
            //TODO :persist in database
            ProductCreatedEvent event=new ProductCreatedEvent(productId,product.getTitle(),product.getPrice(), product.getQuantity());
            logger.info("before publishing new event");
            SendResult<String, ProductCreatedEvent> result=kafkaTemplate.send("mareza",productId, event).get();
            logger.info("Partiton"+result.getRecordMetadata().partition());
            logger.info("topic"+result.getRecordMetadata().topic());
            logger.info("offset"+result.getRecordMetadata().offset());
            logger.info("product send success"+result);
            return productId;
        }catch (Exception e){
            e.printStackTrace();
            throw new Exception();
        }
    }
}
