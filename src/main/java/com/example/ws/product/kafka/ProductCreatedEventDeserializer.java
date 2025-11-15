package com.example.ws.product.kafka;

import com.example.ws.product.event.ProductCreatedEvent;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.errors.SerializationException;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;

public class ProductCreatedEventDeserializer implements Deserializer<ProductCreatedEvent> {

    private final JsonMapper mapper = JsonMapper.builder().build();

    @Override
    public ProductCreatedEvent deserialize(String topic, byte[] data) {
        if (data == null) {
            return null;
        }
        try {
            return mapper.readValue(data, ProductCreatedEvent.class);
        } catch (Exception e) {
            throw new SerializationException("Failed to deserialize ProductCreatedEvent from topic " + topic + ": " + new String(data, StandardCharsets.UTF_8), e);
        }
    }
}
