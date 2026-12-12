package com.ourcar.orchestrator.saga.interfaceadapter.controller;

import com.ourcar.orchestrator.saga.core.event.SagaEvent;
import com.ourcar.orchestrator.saga.core.usecase.inputport.SagaOperations;

public final class SagaController {
    private final SagaOperations operations;

    public SagaController(SagaOperations operations) {
        this.operations = operations;
    }

    public void receive(SagaEvent event) {
        operations.handle(event);
    }
}
