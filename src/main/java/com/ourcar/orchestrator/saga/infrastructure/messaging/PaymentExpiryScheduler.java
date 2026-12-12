package com.ourcar.orchestrator.saga.infrastructure.messaging;

import com.ourcar.orchestrator.saga.core.usecase.inputport.SagaOperations;
import com.ourcar.orchestrator.saga.core.gateway.SagaWorkGateway;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;

@Component
@Profile("prod")
class PaymentExpiryScheduler {
    private static final Logger LOG = LoggerFactory.getLogger(PaymentExpiryScheduler.class);
    private final SagaWorkGateway store;
    private final SagaOperations operations;
    private final Clock clock;

    PaymentExpiryScheduler(SagaWorkGateway store, SagaOperations operations, Clock clock) {
        this.store = store;
        this.operations = operations;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${orchestrator.expiry-poll}")
    void expire() {
        try {
            for (var id : store.duePayments(clock.instant(), 100)) {
                try {
                    operations.scheduleExpiry(id);
                } catch (RuntimeException exception) {
                    LOG.warn("Saga expiry remains pending. sagaId={}, errorType={}", id, exception.getClass().getSimpleName());
                }
            }
        } catch (RuntimeException exception) {
            LOG.warn("Saga expiry query failed. errorType={}", exception.getClass().getSimpleName());
        }
    }
}
