package com.ourcar.orchestrator.saga.infrastructure.messaging;

import com.ourcar.orchestrator.saga.infrastructure.configuration.QueueUrls;
import com.ourcar.orchestrator.saga.core.gateway.SagaStore;
import com.ourcar.orchestrator.saga.core.gateway.SagaWorkGateway;
import com.ourcar.orchestrator.saga.core.gateway.SagaWorkGateway.LeasedMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.SqsClient;

import java.time.Clock;

@Component
@Profile("prod")
class OutboxPublisher {
    private static final Logger LOG = LoggerFactory.getLogger(OutboxPublisher.class);
    private final SagaStore store;
    private final SagaWorkGateway work;
    private final SqsClient sqs;
    private final QueueUrls queues;
    private final Clock clock;

    OutboxPublisher(SagaStore store, SagaWorkGateway work, SqsClient sqs, QueueUrls queues, Clock clock) {
        this.store = store;
        this.work = work;
        this.sqs = sqs;
        this.queues = queues;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "${orchestrator.outbox-poll}")
    void publish() {
        try {
            for (var key : work.dueOutbox(clock.instant(), 25)) {
                try {
                    work.lease(key, clock.instant()).ifPresent(this::publish);
                } catch (RuntimeException exception) {
                    LOG.warn("Saga outbox will retry. key={}, errorType={}", key, exception.getClass().getSimpleName());
                }
            }
        } catch (RuntimeException exception) {
            LOG.warn("Saga outbox query failed. errorType={}", exception.getClass().getSimpleName());
        }
    }

    private void publish(LeasedMessage message) {
        if (store.find(message.sagaId()).filter(saga -> saga.allowsPublication(message.type(), message.id())).isPresent()) {
            sqs.sendMessage(req -> req.queueUrl(queues.forDestination(message.type().destination()))
                    .messageBody(message.body()));
        }
        work.finish(message);
    }
}
