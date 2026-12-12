package com.ourcar.orchestrator.saga.core.usecase.inputport;

import com.ourcar.orchestrator.saga.core.event.SagaEvent;

import java.util.UUID;

public interface SagaOperations {
    void handle(SagaEvent event);
    void scheduleExpiry(UUID sagaId);
}
