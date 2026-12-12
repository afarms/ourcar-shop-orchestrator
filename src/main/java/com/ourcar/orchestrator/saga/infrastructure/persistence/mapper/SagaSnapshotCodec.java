package com.ourcar.orchestrator.saga.infrastructure.persistence.mapper;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.PropertyAccessor;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ourcar.orchestrator.saga.core.entity.Saga;
import org.springframework.stereotype.Component;

@Component
public class SagaSnapshotCodec {
    private final ObjectMapper json;

    public SagaSnapshotCodec(ObjectMapper json) {
        this.json = json.copy().setVisibility(PropertyAccessor.ALL, JsonAutoDetect.Visibility.NONE)
                .setVisibility(PropertyAccessor.FIELD, JsonAutoDetect.Visibility.ANY);
    }

    public String write(Saga saga) {
        try {
            return json.writeValueAsString(saga);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Cannot encode saga state.");
        }
    }

    public Saga read(String body) {
        try {
            return json.readValue(body, Saga.class);
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Cannot decode saga state.");
        }
    }
}
