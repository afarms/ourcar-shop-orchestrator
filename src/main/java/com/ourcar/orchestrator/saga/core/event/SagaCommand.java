package com.ourcar.orchestrator.saga.core.event;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record SagaCommand(UUID messageId, UUID sagaId, UUID correlationId, long version, Instant timestamp,
                          Type type, Map<String, Object> payload) {
    public SagaCommand {
        payload = Map.copyOf(payload);
    }

    public enum Destination { ORCHESTRATOR, INVENTORY, SALES, PAYMENT, NOTIFICATION }

    public enum Type {
        ReserveVehicle(Destination.INVENTORY), ConfirmSale(Destination.INVENTORY), ReleaseReservation(Destination.INVENTORY),
        UpdateOrderStatus(Destination.SALES), CompleteOrder(Destination.SALES), CancelOrder(Destination.SALES),
        CreatePayment(Destination.PAYMENT), CancelPayment(Destination.PAYMENT),
        SendEmail(Destination.NOTIFICATION), PaymentFailed(Destination.ORCHESTRATOR);

        private final Destination destination;

        Type(Destination destination) {
            this.destination = destination;
        }

        public Destination destination() {
            return destination;
        }
    }

    @Override
    public String toString() {
        return "SagaCommand[id=" + messageId + ", type=" + type + "]";
    }
}
