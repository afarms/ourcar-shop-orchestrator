package com.ourcar.orchestrator.saga.infrastructure.messaging;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ourcar.orchestrator.saga.core.event.SagaCommand;
import com.ourcar.orchestrator.saga.core.event.SagaEvent;
import com.ourcar.orchestrator.saga.core.event.SagaEvent.Reason;
import com.ourcar.orchestrator.saga.presenter.SagaEnvelopePresenter;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

@Component
public class SagaEnvelopeCodec {
    private static final String SALES = "ourcar-shop-sales-service";
    private static final String INVENTORY = "ourcar-shop-inventory-service";
    private static final String LEGACY_INVENTORY = "vehicle-inventory-service";
    private static final String TRANSITIONAL_INVENTORY = "oucar-shop-inventory-sevice";
    private static final String PAYMENT = "ourcar-shop-payment-service";
    private static final Pattern AMOUNT = Pattern.compile("[0-9]{1,17}\\.[0-9]{2}");
    private static final Pattern UTC = Pattern.compile(
            "[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\\.[0-9]+)?(?:Z|\\+00:00)");
    private final ObjectMapper json;
    private final SagaEnvelopePresenter presenter = new SagaEnvelopePresenter();

    public SagaEnvelopeCodec(ObjectMapper json) {
        this.json = json;
    }

    public SagaEvent read(String body) {
        try {
            var root = json.reader().with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS,
                    DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(body);
            require(root != null && root.isObject() && positive(root, "schemaVersion") == 1);
            time(root, "timestamp");
            var type = string(root, "commandType");
            var source = string(root, "source");
            var payload = root.path("payload");
            require(payload.isObject());
            boolean startsWithoutVersion = Set.of("CreateOrderSaga", "CancelOrderSaga", "OrderPickedUp").contains(type);
            require(!startsWithoutVersion || !root.has("sagaVersion"));
            Long version = startsWithoutVersion ? null : positive(root, "sagaVersion");
            return new SagaEvent(uuid(root, "messageId"), uuid(root, "sagaId"), uuid(root, "correlationId"),
                    uuid(payload, "orderId"), version, payload(type, source, payload));
        } catch (JsonProcessingException | DateTimeParseException | IllegalArgumentException exception) {
            throw invalid();
        }
    }

    public String write(SagaCommand command) {
        try {
            return json.writeValueAsString(presenter.present(command));
        } catch (JsonProcessingException exception) {
            throw new IllegalStateException("Cannot encode outgoing saga command.");
        }
    }

    private SagaEvent.Payload payload(String type, String source, JsonNode value) {
        return switch (type) {
            case "CreateOrderSaga" -> {
                require(SALES.equals(source));
                var email = string(value, "buyerEmail");
                require(email.length() <= 2048 && email.matches("[^\\s@]+@[^\\s@]+"));
                yield new SagaEvent.Created(uuid(value, "buyerId"), uuid(value, "vehicleUnitId"), email);
            }
            case "CancelOrderSaga" -> {
                require(SALES.equals(source));
                yield new SagaEvent.Cancellation(uuid(value, "buyerId"), uuid(value, "vehicleUnitId"), time(value, "requestedAt"));
            }
            case "OrderPickedUp" -> {
                require(SALES.equals(source));
                yield new SagaEvent.PickedUp(time(value, "pickedUpAt"));
            }
            case "VehicleReserved" -> {
                require(isInventory(source));
                yield new SagaEvent.Reserved(uuid(value, "vehicleUnitId"), amount(value));
            }
            case "VehicleUnavailable" -> {
                require(isInventory(source));
                var reason = string(value, "reason");
                require(Set.of("ALREADY_RESERVED", "ALREADY_SOLD", "NOT_FOUND").contains(reason));
                yield new SagaEvent.Unavailable(uuid(value, "vehicleUnitId"), reason);
            }
            case "PaymentApproved" -> {
                require(PAYMENT.equals(source));
                yield new SagaEvent.Approved(uuid(value, "paymentId"), amount(value), time(value, "approvedAt"));
            }
            case "PaymentFailed" -> {
                var reason = Reason.valueOf(string(value, "reason"));
                require((reason == Reason.PAYMENT_DECLINED && PAYMENT.equals(source))
                        || (reason == Reason.PAYMENT_EXPIRED && SagaEnvelopePresenter.SOURCE.equals(source)));
                yield new SagaEvent.Failed(uuid(value, "paymentId"), reason, time(value, "failedAt"));
            }
            case "SagaActionApplied" -> applied(source, value);
            default -> throw invalid();
        };
    }

    private SagaEvent.Applied applied(String source, JsonNode value) {
        var action = string(value, "action");
        var result = string(value, "result");
        String expectedSource = switch (action) {
            case "ConfirmSale", "ReleaseReservation" -> INVENTORY;
            case "CompleteOrder", "CancelOrder" -> SALES;
            case "CancelPayment" -> PAYMENT;
            default -> throw invalid();
        };
        require(INVENTORY.equals(expectedSource) ? isInventory(source) : expectedSource.equals(source));
        require("CancelPayment".equals(action) ? Set.of("VOIDED", "REFUNDED", "NO_CHARGE").contains(result)
                : Set.of("APPLIED", "ALREADY_APPLIED").contains(result));
        return new SagaEvent.Applied(uuid(value, "appliedMessageId"), action, result);
    }

    private boolean isInventory(String source) {
        return INVENTORY.equals(source) || LEGACY_INVENTORY.equals(source) || TRANSITIONAL_INVENTORY.equals(source);
    }

    private BigDecimal amount(JsonNode node) {
        var text = string(node, "amount");
        require("BRL".equals(string(node, "currency")) && AMOUNT.matcher(text).matches());
        var amount = new BigDecimal(text);
        require(amount.signum() > 0);
        return amount;
    }

    private Instant time(JsonNode node, String field) {
        var text = string(node, field);
        require(UTC.matcher(text).matches());
        var value = OffsetDateTime.parse(text);
        require(value.getOffset().equals(ZoneOffset.UTC));
        return value.toInstant();
    }

    private UUID uuid(JsonNode node, String field) {
        var text = string(node, field);
        var value = UUID.fromString(text);
        require(value.toString().equalsIgnoreCase(text));
        return value;
    }

    private long positive(JsonNode node, String field) {
        var value = node.path(field);
        require(value.isIntegralNumber() && value.canConvertToLong() && value.asLong() > 0);
        return value.asLong();
    }

    private String string(JsonNode node, String field) {
        var value = node.path(field);
        require(value.isTextual() && !value.asText().isBlank());
        return value.asText();
    }

    private static void require(boolean valid) {
        if (!valid) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid orchestrator message envelope.");
    }
}
