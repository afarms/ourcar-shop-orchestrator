package com.ourcar.orchestrator.saga.core.enums;

public enum SagaStatus {
    STARTED, WAITING_PAYMENT, CONFIRMING_SALE, WAITING_PICKUP, CANCELING, CANCELED, COMPLETED
}
