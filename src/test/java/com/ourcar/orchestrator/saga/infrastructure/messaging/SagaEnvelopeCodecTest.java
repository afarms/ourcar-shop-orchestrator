package com.ourcar.orchestrator.saga.infrastructure.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.ourcar.orchestrator.saga.core.event.SagaEvent;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SagaEnvelopeCodecTest {
    private static final Instant TIME = Instant.parse("2026-12-16T12:00:00Z");
    private final ObjectMapper json = new ObjectMapper();
    private final SagaEnvelopeCodec codec = new SagaEnvelopeCodec(json);
    private final UUID paymentId = UUID.randomUUID();

    private ObjectNode envelope(String type, String producer) {
        var root = json.createObjectNode().put("schemaVersion", 1).put("commandType", type)
                .put("source", "ourcar-shop-" + producer).put("timestamp", TIME.toString())
                .put("messageId", UUID.randomUUID().toString()).put("sagaId", UUID.randomUUID().toString())
                .put("correlationId", UUID.randomUUID().toString());
        root.putObject("payload").put("orderId", UUID.randomUUID().toString());
        return root;
    }

    @Test
    void readsCancellationAndPickupWithoutASagaVersion() {
        var buyer = UUID.randomUUID();
        var unit = UUID.randomUUID();
        var cancel = envelope("CancelOrderSaga", "sales-service");
        cancel.withObject("/payload").put("buyerId", buyer.toString()).put("vehicleUnitId", unit.toString())
                .put("requestedAt", TIME.toString());
        assertThat(codec.read(cancel.toString()).payload()).isEqualTo(new SagaEvent.Cancellation(buyer, unit, TIME));

        var pickup = envelope("OrderPickedUp", "sales-service");
        pickup.withObject("/payload").put("pickedUpAt", TIME.toString());
        assertThat(codec.read(pickup.toString()).payload()).isEqualTo(new SagaEvent.PickedUp(TIME));
        pickup.put("sagaVersion", 1);
        assertThrows(IllegalArgumentException.class, () -> codec.read(pickup.toString()));
    }

    @Test
    void approvalRequiresPositiveBrlAmountWithTwoDecimalPlaces() {
        var root = envelope("PaymentApproved", "payment-service").put("sagaVersion", 2);
        var data = root.withObject("/payload").put("paymentId", paymentId.toString())
                .put("approvedAt", TIME.toString()).put("amount", "123.45").put("currency", "BRL");
        assertThat(codec.read(root.toString()).payload())
                .isEqualTo(new SagaEvent.Approved(paymentId, new BigDecimal("123.45"), TIME));
        data.put("currency", "USD");
        assertThrows(IllegalArgumentException.class, () -> codec.read(root.toString()));
        data.put("currency", "BRL").put("amount", "0.00");
        assertThrows(IllegalArgumentException.class, () -> codec.read(root.toString()));
        data.put("amount", "123.456");
        assertThrows(IllegalArgumentException.class, () -> codec.read(root.toString()));
    }

    @ParameterizedTest
    @CsvSource({"payment-service,PAYMENT_DECLINED,orchestrator", "orchestrator,PAYMENT_EXPIRED,payment-service"})
    void onlyTheResponsibleProducerCanReportEachFailure(String producer, SagaEvent.Reason reason, String wrong) {
        var root = envelope("PaymentFailed", producer).put("sagaVersion", 2);
        root.withObject("/payload").put("paymentId", paymentId.toString())
                .put("reason", reason.name()).put("failedAt", TIME.toString());
        assertThat(codec.read(root.toString()).payload()).isEqualTo(new SagaEvent.Failed(paymentId, reason, TIME));
        root.put("source", "ourcar-shop-" + wrong);
        assertThrows(IllegalArgumentException.class, () -> codec.read(root.toString()));
    }

    @ParameterizedTest
    @CsvSource({"payment-service,CancelPayment,REFUNDED,APPLIED", "sales-service,CancelOrder,APPLIED,REFUNDED",
            "inventory-service,ReleaseReservation,ALREADY_APPLIED,VOIDED"})
    void validatesCompensationAcknowledgementAgainstActionAndProducer(
            String producer, String action, String result, String invalid) {
        var root = envelope("SagaActionApplied", producer).put("sagaVersion", 3);
        var command = UUID.randomUUID();
        var data = root.withObject("/payload").put("appliedMessageId", command.toString())
                .put("action", action).put("result", result);
        assertThat(codec.read(root.toString()).payload()).isEqualTo(new SagaEvent.Applied(command, action, result));
        data.put("result", invalid);
        assertThrows(IllegalArgumentException.class, () -> codec.read(root.toString()));
        data.put("result", result);
        root.put("source", "ourcar-shop-orchestrator");
        assertThrows(IllegalArgumentException.class, () -> codec.read(root.toString()));
    }
}
