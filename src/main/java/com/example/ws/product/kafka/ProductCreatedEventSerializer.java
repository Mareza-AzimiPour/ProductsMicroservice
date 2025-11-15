package com.example.ws.product.kafka;

import com.example.ws.product.event.ProductCreatedEvent;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.errors.SerializationException;
import tools.jackson.databind.json.JsonMapper;

public class ProductCreatedEventSerializer implements Serializer<ProductCreatedEvent> {

    private final JsonMapper mapper = JsonMapper.builder().build();

    @Override
    public byte[] serialize(String topic, ProductCreatedEvent data) {
        if (data == null) {
            return null;
        }
        try {
            return mapper.writeValueAsBytes(data);
        } catch (Exception e) {
            throw new SerializationException("Failed to serialize ProductCreatedEvent for topic " + topic, e);
        }
    }
}
