package com.ourcar.orchestrator.saga.infrastructure.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ourcar.orchestrator.saga.core.event.SagaCommand.Destination;
import com.ourcar.orchestrator.saga.core.event.SagaCommand.Type;
import com.ourcar.orchestrator.saga.core.usecase.inputport.SagaOperations;
import com.ourcar.orchestrator.saga.infrastructure.configuration.QueueUrls;
import com.ourcar.orchestrator.saga.core.gateway.SagaStore;
import com.ourcar.orchestrator.saga.core.gateway.SagaWorkGateway;
import com.ourcar.orchestrator.saga.core.gateway.SagaWorkGateway.LeasedMessage;
import com.ourcar.orchestrator.saga.interfaceadapter.controller.SagaController;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.time.Clock;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(OutputCaptureExtension.class)
class SagaTransportTest {
    private static final String EMAIL = "private-buyer@example.com";
    private final SqsClient sqs = mock(SqsClient.class);
    private final SagaOperations operations = mock(SagaOperations.class);
    private final SagaEnvelopeCodec codec = new SagaEnvelopeCodec(new ObjectMapper());
    private final QueueUrls queues = new QueueUrls(Map.of(Destination.ORCHESTRATOR, "orchestrator",
            Destination.PAYMENT, "payment"));

    @Test
    void deletesOnlyAfterSuccessfulOrchestration() {
        //arrange
        receive(creation());
        var consumer = new OrchestratorSqsConsumer(sqs, codec, new SagaController(operations), queues);

        //act
        consumer.poll();

        //verify
        var order = inOrder(operations, sqs);
        order.verify(operations).handle(argThat(event -> event.payload() instanceof
                com.ourcar.orchestrator.saga.core.event.SagaEvent.Created created && EMAIL.equals(created.buyerEmail())));
        order.verify(sqs).deleteMessage(org.mockito.ArgumentMatchers.<Consumer<DeleteMessageRequest.Builder>>any());
    }

    @Test
    void processingFailureKeepsTheMessageAndRedactsEmailInLogs(CapturedOutput output) {
        //arrange
        var body = creation();
        receive(body);
        doThrow(new IllegalStateException("Failure with " + EMAIL)).when(operations).handle(any());
        var consumer = new OrchestratorSqsConsumer(sqs, codec, new SagaController(operations), queues);

        //act
        consumer.poll();

        //assert
        assertThat(output.getAll()).contains("IllegalStateException").doesNotContain(EMAIL, body);

        //verify
        verify(sqs, never()).deleteMessage(org.mockito.ArgumentMatchers.<Consumer<DeleteMessageRequest.Builder>>any());
    }

    @Test
    void failedSendLeavesTheDurableOutboxForRetryWithoutLoggingThePayload(CapturedOutput output) {
        //arrange
        var store = mock(SagaStore.class);
        var work = mock(SagaWorkGateway.class);
        var saga = mock(com.ourcar.orchestrator.saga.core.entity.Saga.class);
        UUID id = UUID.randomUUID();
        UUID sagaId = UUID.randomUUID();
        var key = "OUTBOX#" + id;
        var body = "{\"buyerEmail\":\"" + EMAIL + "\"}";
        var pending = new LeasedMessage(key, "lease", sagaId, id, Type.CreatePayment, body);
        when(work.dueOutbox(any(), eq(25))).thenReturn(java.util.List.of(key));
        when(work.lease(anyString(), any())).thenReturn(Optional.of(pending));
        when(store.find(sagaId)).thenReturn(Optional.of(saga));
        when(saga.allowsPublication(Type.CreatePayment, id)).thenReturn(true);
        when(sqs.sendMessage(org.mockito.ArgumentMatchers.<Consumer<SendMessageRequest.Builder>>any()))
                .thenThrow(new IllegalStateException(body))
                .thenAnswer(invocation -> {
                    var builder = SendMessageRequest.builder();
                    invocation.<Consumer<SendMessageRequest.Builder>>getArgument(0).accept(builder);
                    assertThat(builder.build().messageBody()).isEqualTo(body);
                    return null;
                });
        var publisher = new OutboxPublisher(store, work, sqs, queues, Clock.systemUTC());

        //act
        publisher.publish();
        publisher.publish();

        //assert
        assertThat(output.getAll()).contains("Saga outbox will retry").doesNotContain(EMAIL);

        //verify
        verify(sqs, times(2)).sendMessage(org.mockito.ArgumentMatchers.<Consumer<SendMessageRequest.Builder>>any());
        verify(work).finish(pending);
    }

    private void receive(String body) {
        var message = Message.builder().messageId("sqs-id").receiptHandle("receipt").body(body).build();
        when(sqs.receiveMessage(org.mockito.ArgumentMatchers.<Consumer<ReceiveMessageRequest.Builder>>any()))
                .thenReturn(ReceiveMessageResponse.builder().messages(message).build());
    }

    private String creation() {
        return """
                {"schemaVersion":1,"messageId":"%s","sagaId":"%s","correlationId":"%s",
                 "commandType":"CreateOrderSaga","source":"ourcar-shop-sales-service","timestamp":"2026-12-09T15:00:00Z",
                 "payload":{"orderId":"%s","buyerId":"%s","vehicleUnitId":"%s","buyerEmail":"%s"}}
                """.formatted(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                UUID.randomUUID(), UUID.randomUUID(), EMAIL);
    }
}
