package com.ourcar.orchestrator.saga.core.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record SagaEvent(UUID messageId, UUID sagaId, UUID correlationId, UUID orderId, Long version, Payload payload) {
    public sealed interface Payload permits Created, Cancellation, Reserved, Unavailable, Approved, Failed, Applied, PickedUp {}
    public record Created(UUID buyerId, UUID unitId, String buyerEmail) implements Payload {
        @Override
        public String toString() {
            return "Created[REDACTED]";
        }
    }
    public record Cancellation(UUID buyerId, UUID unitId, Instant requestedAt) implements Payload {}
    public record Reserved(UUID unitId, BigDecimal amount) implements Payload {}
    public record Unavailable(UUID unitId, String reason) implements Payload {}
    public record Approved(UUID paymentId, BigDecimal amount, Instant approvedAt) implements Payload {}
    public record Failed(UUID paymentId, Reason reason, Instant failedAt) implements Payload {}
    public record Applied(UUID commandId, String action, String result) implements Payload {}
    public record PickedUp(Instant pickedUpAt) implements Payload {}

    public enum Reason {
        VEHICLE_UNAVAILABLE, CUSTOMER_CANCELED, PAYMENT_DECLINED, PAYMENT_EXPIRED, LATE_APPROVAL
    }
}
