package com.ourcar.orchestrator.saga.core.usecase;

import com.ourcar.orchestrator.saga.core.entity.Saga;
import com.ourcar.orchestrator.saga.core.event.SagaEvent;
import com.ourcar.orchestrator.saga.core.gateway.SagaStore;
import com.ourcar.orchestrator.saga.core.usecase.inputport.SagaOperations;

import java.time.Clock;
import java.time.Duration;
import java.util.UUID;

public final class OrchestrateSaga implements SagaOperations {
    private static final int MAX_ATTEMPTS = 6;
    private final SagaStore store;
    private final Clock clock;
    private final Duration paymentTimeout;
    private final Duration retention;

    public OrchestrateSaga(SagaStore store, Clock clock, Duration paymentTimeout, Duration retention) {
        if (paymentTimeout.isZero() || paymentTimeout.isNegative() || retention.isZero() || retention.isNegative()) {
            throw new IllegalArgumentException("Payment timeout and retention must be positive.");
        }
        this.store = store;
        this.clock = clock;
        this.paymentTimeout = paymentTimeout;
        this.retention = retention;
    }

    @Override
    public void handle(SagaEvent event) {
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            if (store.processed(event.messageId())) {
                return;
            }
            var saga = store.find(event.sagaId()).orElseGet(() -> Saga.start(event));
            var revision = saga.version();
            var now = clock.instant();
            var commands = saga.apply(event, now, paymentTimeout);
            if (store.commit(saga, revision, event.messageId(), commands, now.plus(retention))) {
                return;
            }
        }
        throw new IllegalStateException("Saga version conflict. Retry on redelivery.");
    }

    @Override
    public void scheduleExpiry(UUID sagaId) {
        for (int attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
            var saga = store.find(sagaId).orElse(null);
            if (saga == null) {
                return;
            }
            var revision = saga.version();
            var now = clock.instant();
            var messages = saga.queueExpiry(now);
            if (messages.isEmpty() || store.commit(saga, revision, null, messages, now.plus(retention))) {
                return;
            }
        }
        throw new IllegalStateException("Saga version conflict while scheduling expiration.");
    }
}
