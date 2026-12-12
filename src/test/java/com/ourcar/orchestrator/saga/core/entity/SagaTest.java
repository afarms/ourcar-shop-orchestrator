package com.ourcar.orchestrator.saga.core.entity;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.ourcar.orchestrator.saga.core.event.SagaCommand;
import com.ourcar.orchestrator.saga.core.event.SagaCommand.Type;
import com.ourcar.orchestrator.saga.core.event.SagaEvent;
import com.ourcar.orchestrator.saga.core.event.SagaEvent.*;
import com.ourcar.orchestrator.saga.infrastructure.messaging.SagaEnvelopeCodec;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static com.ourcar.orchestrator.saga.core.enums.SagaStatus.*;
import static com.ourcar.orchestrator.saga.core.event.SagaCommand.Type.*;
import static org.assertj.core.api.Assertions.assertThat;

class SagaTest {
    private static final Instant NOW = Instant.parse("2026-12-09T15:00:00Z");
    private static final Duration TIMEOUT = Duration.ofMinutes(30);
    private static final String EMAIL = "buyer@example.com";
    private static final BigDecimal AMOUNT = new BigDecimal("125000.00");
    private final UUID sagaId = UUID.randomUUID();
    private final UUID order = UUID.randomUUID();
    private final UUID buyer = UUID.randomUUID();
    private final UUID unit = UUID.randomUUID();
    private final UUID correlation = UUID.randomUUID();

    @Test
    void happyPathWaitsForInventoryAndSalesBeforeNotifyingThenFinishesOnPickup() {
        //arrange
        var scenario = new Scenario();
        var payment = scenario.reserve();

        //act
        var sale = only(scenario.approve(payment), ConfirmSale);
        var wrongAck = scenario.deliver(sale.version(), new Applied(UUID.randomUUID(), "ConfirmSale", "APPLIED"));
        var complete = only(scenario.ack(sale), CompleteOrder);
        var repeated = scenario.ack(sale);
        var email = only(scenario.ack(complete), SendEmail);
        var waiting = scenario.saga.status();
        var pickup = scenario.deliver(null, new PickedUp(NOW.plusSeconds(60)));

        //assert
        assertThat(payment.payload()).containsEntry("buyerEmail", EMAIL).containsEntry("buyerId", buyer)
                .containsEntry("amount", "125000.00").containsEntry("currency", "BRL");
        assertThat(wrongAck).isEmpty();
        assertThat(repeated).isEmpty();
        assertThat(complete.version()).isEqualTo(sale.version());
        assertThat(complete.payload()).containsEntry("inventoryConfirmationMessageId", sale.messageId());
        assertThat(email.payload()).containsEntry("buyerEmail", EMAIL).containsEntry("template", "READY_FOR_PICKUP");
        assertThat(waiting).isEqualTo(WAITING_PICKUP);
        assertThat(pickup).isEmpty();
        assertThat(scenario.saga.status()).isEqualTo(COMPLETED);
        assertThat(payment.toString()).doesNotContain(EMAIL);
    }

    @Test
    void unavailableCancelsSalesAndNotifiesAfterConfirmation() {
        //arrange
        var scenario = new Scenario();

        //act
        var cancel = only(scenario.deliver(scenario.reservation.version(), new Unavailable(unit, "ALREADY_RESERVED")), CancelOrder);
        var beforeAck = scenario.saga.status();
        var email = only(scenario.ack(cancel), SendEmail);

        //assert
        assertThat(beforeAck).isEqualTo(CANCELING);
        assertThat(cancel.payload()).containsEntry("reason", "VEHICLE_UNAVAILABLE");
        assertThat(email.payload()).containsEntry("template", "ORDER_CANCELED")
                .containsEntry("templateData", java.util.Map.of("reason", "VEHICLE_UNAVAILABLE"));
        assertThat(scenario.saga.status()).isEqualTo(CANCELED);
    }

    @Test
    void declinedPaymentWaitsForAllCompensationsAndReconcilesLaterApproval() {
        //arrange
        var scenario = new Scenario();
        var payment = scenario.reserve();

        //act
        var actions = scenario.deliver(payment.version(), new Failed(paymentId(payment), Reason.PAYMENT_DECLINED, NOW));
        var email = scenario.finishUnpaid(actions);
        var late = only(scenario.approve(payment), CancelPayment);
        var duplicates = scenario.approve(payment);
        var finalAck = scenario.ack(late, "REFUNDED");

        //assert
        assertThat(actions).extracting(SagaCommand::type).containsExactlyInAnyOrder(CancelOrder, ReleaseReservation, CancelPayment);
        assertThat(email.payload()).containsEntry("buyerEmail", EMAIL).containsEntry("template", "ORDER_CANCELED");
        assertThat(late.payload()).containsEntry("reason", "LATE_APPROVAL");
        assertThat(duplicates).isEmpty();
        assertThat(finalAck).isEmpty();
        assertThat(scenario.saga.status()).isEqualTo(CANCELED);
    }

    @Test
    void cancellationBeforeCreationDefersEmailAndNeverStartsReservation() {
        //arrange
        var cancellation = event(null, new Cancellation(buyer, unit, NOW));
        var saga = Saga.start(cancellation);

        //act
        var cancel = only(saga.apply(cancellation, NOW, TIMEOUT), CancelOrder);
        var ack = saga.apply(event(cancel.version(), new Applied(cancel.messageId(), "CancelOrder", "APPLIED")), NOW, TIMEOUT);
        var creation = event(null, new Created(buyer, unit, EMAIL));
        var email = only(saga.apply(creation, NOW, TIMEOUT), SendEmail);
        var repeated = saga.apply(creation, NOW, TIMEOUT);

        //assert
        assertThat(ack).isEmpty();
        assertThat(email.payload()).containsEntry("buyerEmail", EMAIL);
        assertThat(repeated).isEmpty();
        assertThat(saga.status()).isEqualTo(CANCELED);
    }

    @Test
    void cancellationDuringReservationAlreadyQueuesReleaseForLateSuccess() {
        //arrange
        var scenario = new Scenario();

        //act
        var compensation = scenario.cancel();
        var late = scenario.deliver(scenario.reservation.version(), new Reserved(unit, AMOUNT));
        var release = find(compensation, ReleaseReservation);
        var cancel = find(compensation, CancelOrder);
        var waiting = scenario.ack(cancel);
        var email = only(scenario.ack(release), SendEmail);

        //assert
        assertThat(compensation).extracting(SagaCommand::type).containsExactlyInAnyOrder(CancelOrder, ReleaseReservation);
        assertThat(late).isEmpty();
        assertThat(waiting).isEmpty();
        assertThat(release.payload()).containsEntry("releaseSoldUnit", false);
        assertThat(email.payload()).containsEntry("template", "ORDER_CANCELED");
    }

    @Test
    void paidCancellationWaitsForRefundBeforeReleasingSoldUnitAndCancelingSales() {
        //arrange
        var scenario = new Scenario();
        var sale = only(scenario.approve(scenario.reserve()), ConfirmSale);

        //act
        var payment = only(scenario.cancel(), CancelPayment);
        var ignoredSale = scenario.ack(sale);
        var contradictoryVoid = scenario.ack(payment, "VOIDED");
        var release = only(scenario.ack(payment, "REFUNDED"), ReleaseReservation);
        var cancel = only(scenario.ack(release), CancelOrder);
        var email = only(scenario.ack(cancel), SendEmail);

        //assert
        assertThat(ignoredSale).isEmpty();
        assertThat(contradictoryVoid).isEmpty();
        assertThat(release.payload()).containsEntry("releaseSoldUnit", true);
        assertThat(email.payload()).containsEntry("template", "ORDER_CANCELED");
        assertThat(scenario.saga.status()).isEqualTo(CANCELED);
    }

    @Test
    void expiryPublishesOneStableEventThenRunsTheWholeCompensation() {
        //arrange
        var scenario = new Scenario();
        var payment = scenario.reserve();
        var deadline = scenario.saga.paymentDeadline();
        var codec = new SagaEnvelopeCodec(new ObjectMapper());

        //act
        var premature = scenario.saga.queueExpiry(deadline.minusNanos(1));
        var expiry = only(scenario.saga.queueExpiry(deadline), PaymentFailed);
        var repeated = scenario.saga.queueExpiry(deadline.plusSeconds(1));
        var actions = scenario.saga.apply(codec.read(codec.write(expiry)), deadline, TIMEOUT);
        var email = scenario.finishUnpaid(actions);

        //assert
        assertThat(premature).isEmpty();
        assertThat(repeated).isEmpty();
        assertThat(expiry.version()).isEqualTo(payment.version());
        assertThat(expiry.payload()).containsEntry("reason", "PAYMENT_EXPIRED");
        assertThat(actions).extracting(SagaCommand::type).containsExactlyInAnyOrder(CancelOrder, ReleaseReservation, CancelPayment);
        assertThat(email.payload()).containsEntry("templateData", java.util.Map.of("reason", "PAYMENT_EXPIRED"));
        assertThat(scenario.saga.status()).isEqualTo(CANCELED);
    }

    @Test
    void expiresAndRefundsAnApprovalAtTheDeadlineWithoutConfirmingSale() {
        //arrange
        var scenario = new Scenario();
        var payment = scenario.reserve();
        var deadline = scenario.saga.paymentDeadline();

        //act
        var commands = scenario.saga.apply(event(payment.version(), new Approved(paymentId(payment), AMOUNT, deadline)),
                deadline, TIMEOUT);

        //assert
        assertThat(commands).extracting(SagaCommand::type).doesNotContain(ConfirmSale);
        assertThat(find(commands, CancelPayment).payload()).containsEntry("reason", "LATE_APPROVAL");
        assertThat(scenario.saga.status()).isEqualTo(CANCELING);
    }

    private SagaEvent event(Long version, Payload payload) {
        return new SagaEvent(UUID.randomUUID(), sagaId, correlation, order, version, payload);
    }

    private UUID paymentId(SagaCommand command) {
        return (UUID) command.payload().get("paymentId");
    }

    private SagaCommand only(List<SagaCommand> commands, Type type) {
        assertThat(commands).extracting(SagaCommand::type).containsExactly(type);
        return commands.getFirst();
    }

    private SagaCommand find(List<SagaCommand> commands, Type type) {
        return commands.stream().filter(command -> command.type() == type).findFirst().orElseThrow();
    }

    private final class Scenario {
        private final Saga saga;
        private final SagaCommand reservation;

        Scenario() {
            var creation = event(null, new Created(buyer, unit, EMAIL));
            saga = Saga.start(creation);
            reservation = only(saga.apply(creation, NOW, TIMEOUT), ReserveVehicle);
        }

        SagaCommand reserve() {
            var commands = deliver(reservation.version(), new Reserved(unit, AMOUNT));
            assertThat(commands).extracting(SagaCommand::type).containsExactly(UpdateOrderStatus, CreatePayment);
            return find(commands, CreatePayment);
        }

        List<SagaCommand> approve(SagaCommand payment) {
            return deliver(payment.version(), new Approved(paymentId(payment), AMOUNT, NOW.plusSeconds(1)));
        }

        List<SagaCommand> cancel() {
            return deliver(null, new Cancellation(buyer, unit, NOW));
        }

        List<SagaCommand> ack(SagaCommand command) {
            return ack(command, "APPLIED");
        }

        List<SagaCommand> ack(SagaCommand command, String result) {
            return deliver(command.version(), new Applied(command.messageId(), command.type().name(), result));
        }

        List<SagaCommand> deliver(Long version, Payload payload) {
            return saga.apply(event(version, payload), NOW, TIMEOUT);
        }

        SagaCommand finishUnpaid(List<SagaCommand> actions) {
            assertThat(ack(find(actions, CancelOrder))).isEmpty();
            assertThat(ack(find(actions, ReleaseReservation))).isEmpty();
            return only(ack(find(actions, CancelPayment), "VOIDED"), SendEmail);
        }
    }
}
