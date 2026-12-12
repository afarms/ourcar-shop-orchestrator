package com.ourcar.orchestrator.saga.infrastructure.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ourcar.orchestrator.saga.core.event.SagaEvent;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class InventorySourceTest {
    @ParameterizedTest
    @ValueSource(strings = {"ourcar-shop-inventory-service", "vehicle-inventory-service", "oucar-shop-inventory-sevice"})
    void acceptsReservationAndAcknowledgementFromCurrentAndLegacyInventoryNames(String source) {
        //arrange
        var json = new ObjectMapper();
        var codec = new SagaEnvelopeCodec(json);
        var message = json.createObjectNode().put("schemaVersion", 1).put("sagaVersion", 2)
                .put("source", source).put("timestamp", "2026-12-09T15:00:00Z")
                .put("messageId", UUID.randomUUID().toString()).put("sagaId", UUID.randomUUID().toString())
                .put("correlationId", UUID.randomUUID().toString());
        var orderId = UUID.randomUUID().toString();
        var reservation = message.deepCopy().put("commandType", "VehicleReserved");
        reservation.putObject("payload").put("orderId", orderId).put("vehicleUnitId", UUID.randomUUID().toString())
                .put("amount", "100.00").put("currency", "BRL");
        var confirmation = message.deepCopy().put("commandType", "SagaActionApplied");
        confirmation.putObject("payload").put("orderId", orderId).put("action", "ConfirmSale").put("result", "APPLIED")
                .put("appliedMessageId", UUID.randomUUID().toString());

        //act
        var reserved = codec.read(reservation.toString());
        var applied = codec.read(confirmation.toString());

        //assert
        assertThat(reserved.payload()).isInstanceOf(SagaEvent.Reserved.class);
        assertThat(applied.payload()).isInstanceOf(SagaEvent.Applied.class);
    }
}
