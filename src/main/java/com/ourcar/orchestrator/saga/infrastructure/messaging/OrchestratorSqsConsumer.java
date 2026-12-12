package com.ourcar.orchestrator.saga.infrastructure.messaging;

import com.ourcar.orchestrator.saga.core.event.SagaCommand.Destination;
import com.ourcar.orchestrator.saga.infrastructure.configuration.QueueUrls;
import com.ourcar.orchestrator.saga.interfaceadapter.controller.SagaController;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.services.sqs.SqsClient;

@Component
@Profile("prod")
class OrchestratorSqsConsumer {
    private static final Logger LOG = LoggerFactory.getLogger(OrchestratorSqsConsumer.class);
    private final SqsClient sqs;
    private final SagaEnvelopeCodec codec;
    private final SagaController controller;
    private final String queue;

    OrchestratorSqsConsumer(SqsClient sqs, SagaEnvelopeCodec codec, SagaController controller, QueueUrls queues) {
        this.sqs = sqs;
        this.codec = codec;
        this.controller = controller;
        this.queue = queues.forDestination(Destination.ORCHESTRATOR);
    }

    @Scheduled(fixedDelay = 250)
    void poll() {
        try {
            var messages = sqs.receiveMessage(req -> req.queueUrl(queue).waitTimeSeconds(10).maxNumberOfMessages(1));
            for (var message : messages.messages()) {
                try {
                    controller.receive(codec.read(message.body()));
                    sqs.deleteMessage(req -> req.queueUrl(queue).receiptHandle(message.receiptHandle()));
                } catch (RuntimeException exception) {
                    LOG.warn("Saga message remains pending. sqsMessageId={}, errorType={}",
                            message.messageId(), exception.getClass().getSimpleName());
                }
            }
        } catch (RuntimeException exception) {
            LOG.warn("Orchestrator SQS receive failed. errorType={}", exception.getClass().getSimpleName());
        }
    }
}
