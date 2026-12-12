package com.ourcar.orchestrator.saga.core.entity;

import com.ourcar.orchestrator.saga.core.enums.SagaStatus;
import com.ourcar.orchestrator.saga.core.event.SagaCommand;
import com.ourcar.orchestrator.saga.core.event.SagaCommand.Type;
import com.ourcar.orchestrator.saga.core.event.SagaEvent;
import com.ourcar.orchestrator.saga.core.event.SagaEvent.Reason;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static com.ourcar.orchestrator.saga.core.enums.SagaStatus.*;
import static com.ourcar.orchestrator.saga.core.event.SagaCommand.Type.*;

public final class Saga {
    private UUID id;
    private UUID correlationId;
    private UUID orderId;
    private UUID buyerId;
    private UUID unitId;
    private String buyerEmail;
    private SagaStatus status;
    private long version;
    private BigDecimal amount;
    private UUID paymentId;
    private Instant paymentDeadline;
    private Instant acceptedApproval;
    private Instant lastLateApproval;
    private Reason cancelReason;
    private boolean paidCancellation;
    private boolean cancellationNotified;
    private boolean expiryQueued;
    private final Map<Type, Step> steps = new EnumMap<>(Type.class);

    private Saga() {}

    public static Saga start(SagaEvent event) {
        var saga = new Saga();
        saga.id = event.sagaId();
        saga.correlationId = event.correlationId();
        saga.orderId = event.orderId();
        switch (event.payload()) {
            case SagaEvent.Created created -> {
                saga.buyerId = created.buyerId();
                saga.unitId = created.unitId();
            }
            case SagaEvent.Cancellation cancellation -> {
                saga.buyerId = cancellation.buyerId();
                saga.unitId = cancellation.unitId();
            }
            default -> throw new IllegalStateException("Saga initiation is not available yet.");
        }
        return saga;
    }

    public List<SagaCommand> apply(SagaEvent event, Instant now, Duration paymentTimeout) {
        checkBinding(event);
        version = Math.incrementExact(version);
        var out = new ArrayList<SagaCommand>();
        switch (event.payload()) {
            case SagaEvent.Created created -> {
                checkBuyer(created.buyerId(), created.unitId());
                if (buyerEmail == null) {
                    buyerEmail = created.buyerEmail();
                }
                if (status == null) {
                    status = STARTED;
                    issue(out, ReserveVehicle, now, unitPayload());
                }
                finishCancellation(out, now);
            }
            case SagaEvent.Cancellation cancellation -> {
                checkBuyer(cancellation.buyerId(), cancellation.unitId());
                if (status != COMPLETED && status != CANCELING && status != CANCELED) {
                    beginCancellation(out, now, Reason.CUSTOMER_CANCELED, Reason.CUSTOMER_CANCELED);
                }
            }
            case SagaEvent.Reserved reserved -> {
                require(unitId.equals(reserved.unitId()));
                if (status == STARTED && matchesVersion(ReserveVehicle, event.version())) {
                    reserve(out, now, paymentTimeout, reserved.amount());
                }
                // Cancellation already durably emits ReleaseReservation even if the reserve reply was in flight.
            }
            case SagaEvent.Unavailable unavailable -> {
                require(unitId.equals(unavailable.unitId()));
                if (status == STARTED && matchesVersion(ReserveVehicle, event.version())) {
                    beginCancellation(out, now, Reason.VEHICLE_UNAVAILABLE, null);
                }
            }
            case SagaEvent.Approved approved -> {
                checkPayment(approved.paymentId());
                require(amount.compareTo(approved.amount()) == 0);
                if (matchesVersion(CreatePayment, event.version())) {
                    approve(out, now, approved);
                }
            }
            case SagaEvent.Failed failed -> {
                checkPayment(failed.paymentId());
                if (status == WAITING_PAYMENT && matchesVersion(CreatePayment, event.version())) {
                    if (failed.reason() == Reason.PAYMENT_EXPIRED) {
                        require(!now.isBefore(paymentDeadline) && failed.failedAt().equals(paymentDeadline));
                    }
                    beginCancellation(out, now, failed.reason(), failed.reason());
                }
            }
            case SagaEvent.Applied applied -> acknowledge(out, now, event.version(), applied);
            case SagaEvent.PickedUp ignored -> {
                if (status == WAITING_PICKUP || (status == CONFIRMING_SALE && confirmed(ConfirmSale))) {
                    status = COMPLETED;
                }
            }
        }
        return List.copyOf(out);
    }

    public List<SagaCommand> queueExpiry(Instant now) {
        if (status != WAITING_PAYMENT || expiryQueued || paymentDeadline.isAfter(now)) {
            return List.of();
        }
        version = Math.incrementExact(version);
        expiryQueued = true;
        var expiry = new SagaCommand(idFor(PaymentFailed, steps.get(CreatePayment).version()), id, correlationId,
                steps.get(CreatePayment).version(), paymentDeadline, PaymentFailed,
                Map.of("orderId", orderId, "paymentId", paymentId, "reason", Reason.PAYMENT_EXPIRED.name(),
                        "failedAt", paymentDeadline.toString()));
        return List.of(expiry);
    }

    private void reserve(List<SagaCommand> out, Instant now, Duration timeout, BigDecimal value) {
        status = WAITING_PAYMENT;
        amount = value;
        paymentId = UUID.nameUUIDFromBytes((id + ":payment").getBytes(StandardCharsets.UTF_8));
        paymentDeadline = now.plus(timeout);
        issue(out, UpdateOrderStatus, now, Map.of("orderId", orderId, "status", "RESERVED",
                "amount", amount.toPlainString(), "currency", "BRL"));
        issue(out, CreatePayment, now, Map.of("orderId", orderId, "buyerId", buyerId, "buyerEmail", buyerEmail,
                "paymentId", paymentId, "amount", amount.toPlainString(), "currency", "BRL",
                "expiresAt", paymentDeadline.toString()));
    }

    private void approve(List<SagaCommand> out, Instant now, SagaEvent.Approved approved) {
        if (status == WAITING_PAYMENT) {
            if (!approved.approvedAt().isBefore(paymentDeadline)) {
                lastLateApproval = approved.approvedAt();
                beginCancellation(out, now, Reason.PAYMENT_EXPIRED, Reason.LATE_APPROVAL);
                return;
            }
            status = CONFIRMING_SALE;
            acceptedApproval = approved.approvedAt();
            issue(out, ConfirmSale, now, unitPayload());
            steps.put(CompleteOrder, plan(CompleteOrder, now));
        } else if ((status == CANCELING || status == CANCELED) && !approved.approvedAt().equals(acceptedApproval)
                && (lastLateApproval == null || approved.approvedAt().isAfter(lastLateApproval))) {
            lastLateApproval = approved.approvedAt();
            cancelPayment(out, now, Reason.LATE_APPROVAL);
        }
    }

    private void beginCancellation(List<SagaCommand> out, Instant now, Reason reason, Reason paymentReason) {
        paidCancellation = status == CONFIRMING_SALE || status == WAITING_PICKUP;
        status = CANCELING;
        cancelReason = reason;
        if (!paidCancellation) {
            cancelOrder(out, now);
        }
        if (paymentId != null) {
            cancelPayment(out, now, paymentReason);
        }
        if (!paidCancellation && reason != Reason.VEHICLE_UNAVAILABLE && steps.containsKey(ReserveVehicle)) {
            release(out, now);
        }
    }

    private void cancelPayment(List<SagaCommand> out, Instant now, Reason reason) {
        issue(out, CancelPayment, now, Map.of("orderId", orderId, "paymentId", paymentId, "reason", reason.name()));
    }

    private void cancelOrder(List<SagaCommand> out, Instant now) {
        issue(out, CancelOrder, now, Map.of("orderId", orderId, "reason", cancelReason.name()));
    }

    private void release(List<SagaCommand> out, Instant now) {
        issue(out, ReleaseReservation, now, Map.of("orderId", orderId, "vehicleUnitId", unitId,
                "reason", cancelReason.name(), "releaseSoldUnit", paidCancellation));
    }

    private void acknowledge(List<SagaCommand> out, Instant now, Long decisionVersion, SagaEvent.Applied applied) {
        var type = Type.valueOf(applied.action());
        var step = steps.get(type);
        if (step == null || !step.id().equals(applied.commandId()) || !matchesVersion(type, decisionVersion)
                || step.confirmed()) {
            return;
        }
        switch (type) {
            case ConfirmSale -> {
                if (status == CONFIRMING_SALE) {
                    confirm(type, step);
                    out.add(command(CompleteOrder, steps.get(CompleteOrder), Map.of("orderId", orderId,
                            "status", "WAITING_PICKUP", "inventoryConfirmationMessageId", step.id(),
                            "amount", amount.toPlainString(), "currency", "BRL")));
                }
            }
            case CompleteOrder -> {
                if (status == CONFIRMING_SALE && confirmed(ConfirmSale)) {
                    confirm(type, step);
                    status = WAITING_PICKUP;
                    notify(out, now, "READY_FOR_PICKUP", Map.of());
                }
            }
            case CancelPayment, ReleaseReservation, CancelOrder -> {
                if (status == CANCELING || status == CANCELED) {
                    if (type == CancelPayment && paidCancellation && "VOIDED".equals(applied.result())) {
                        return;
                    }
                    confirm(type, step);
                    advancePaidCancellation(out, now);
                    finishCancellation(out, now);
                }
            }
            default -> throw new IllegalArgumentException("Unsupported acknowledgement.");
        }
    }

    private void advancePaidCancellation(List<SagaCommand> out, Instant now) {
        if (!paidCancellation || !confirmed(CancelPayment)) {
            return;
        }
        if (!steps.containsKey(ReleaseReservation)) {
            release(out, now);
        } else if (confirmed(ReleaseReservation) && !steps.containsKey(CancelOrder)) {
            cancelOrder(out, now);
        }
    }

    private void finishCancellation(List<SagaCommand> out, Instant now) {
        if (status == CANCELING && confirmed(CancelOrder)
                && (paymentId == null || confirmed(CancelPayment))
                && (!steps.containsKey(ReserveVehicle) || cancelReason == Reason.VEHICLE_UNAVAILABLE
                    || confirmed(ReleaseReservation))) {
            status = CANCELED;
        }
        if (status == CANCELED && !cancellationNotified && buyerEmail != null
                && (!steps.containsKey(CancelPayment) || confirmed(CancelPayment))) {
            cancellationNotified = true;
            notify(out, now, "ORDER_CANCELED", Map.of("reason", cancelReason.name()));
        }
    }

    private void notify(List<SagaCommand> out, Instant now, String template, Map<String, String> templateData) {
        issue(out, SendEmail, now, Map.of("orderId", orderId, "buyerId", buyerId, "buyerEmail", buyerEmail,
                "template", template, "templateData", templateData));
    }

    private void issue(List<SagaCommand> out, Type type, Instant now, Map<String, Object> payload) {
        var step = plan(type, now);
        steps.put(type, step);
        out.add(command(type, step, payload));
    }

    private Step plan(Type type, Instant now) {
        return new Step(idFor(type, version), version, now, false);
    }

    private SagaCommand command(Type type, Step step, Map<String, Object> payload) {
        return new SagaCommand(step.id(), id, correlationId, step.version(), step.timestamp(), type, payload);
    }

    private void confirm(Type type, Step step) {
        steps.put(type, new Step(step.id(), step.version(), step.timestamp(), true));
    }

    private boolean confirmed(Type type) {
        return steps.containsKey(type) && steps.get(type).confirmed();
    }

    private boolean matchesVersion(Type type, Long incoming) {
        return incoming != null && steps.containsKey(type) && steps.get(type).version() == incoming;
    }

    private Map<String, Object> unitPayload() {
        return Map.of("orderId", orderId, "vehicleUnitId", unitId);
    }

    private UUID idFor(Type type, long revision) {
        return UUID.nameUUIDFromBytes((id + ":" + type + ":" + revision).getBytes(StandardCharsets.UTF_8));
    }

    private void checkBinding(SagaEvent event) {
        require(orderId.equals(event.orderId()) && correlationId.equals(event.correlationId()) && id.equals(event.sagaId()));
    }

    private void checkBuyer(UUID incomingBuyer, UUID incomingUnit) {
        require(buyerId.equals(incomingBuyer) && unitId.equals(incomingUnit));
    }

    private void checkPayment(UUID incomingPayment) {
        require(incomingPayment.equals(paymentId));
    }

    private static void require(boolean matches) {
        if (!matches) {
            throw new IllegalArgumentException("Message does not match the saga.");
        }
    }

    public UUID id() { return id; }
    public long version() { return version; }
    public SagaStatus status() { return status; }
    public Instant paymentDeadline() { return paymentDeadline; }
    public boolean expiryQueued() { return expiryQueued; }

    public boolean allowsPublication(Type type, UUID messageId) {
        return switch (type) {
            case ReserveVehicle, CreatePayment, UpdateOrderStatus, ConfirmSale, CompleteOrder ->
                    status != CANCELING && status != CANCELED && status != COMPLETED;
            case SendEmail -> status != CANCELING && steps.containsKey(SendEmail) && messageId.equals(steps.get(SendEmail).id());
            case PaymentFailed -> status == WAITING_PAYMENT;
            default -> true;
        };
    }

    @Override
    public String toString() {
        return "Saga[id=" + id + ", status=" + status + ", version=" + version + "]";
    }

    private record Step(UUID id, long version, Instant timestamp, boolean confirmed) {}
}
