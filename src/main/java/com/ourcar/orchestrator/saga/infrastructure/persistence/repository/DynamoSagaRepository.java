package com.ourcar.orchestrator.saga.infrastructure.persistence.repository;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.*;

import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatterBuilder;
import java.util.*;

@Repository
@Profile("prod")
public class DynamoSagaRepository implements SagaRepository {
    private static final String KEY = "sagaId";
    private static final String INDEX = "status-paymentDeadline-index";
    private static final String OUTBOX = "OUTBOX";
    private static final java.time.format.DateTimeFormatter INDEX_TIME = new DateTimeFormatterBuilder().appendInstant(9).toFormatter();
    private final DynamoDbClient dynamo;
    private final String table;

    public DynamoSagaRepository(DynamoDbClient dynamo, @Value("${orchestrator.aws.table}") String table) {
        this.dynamo = dynamo;
        this.table = table;
    }

    @Override
    public Optional<String> findSnapshot(UUID sagaId) {
        return get(sagaId.toString()).map(item -> item.get("snapshot").s());
    }

    @Override
    public boolean processed(UUID messageId) {
        return get("INBOX#" + messageId).isPresent();
    }

    @Override
    public boolean commit(State state, long expectedVersion, UUID inbound, List<PendingMessage> commands,
                          Instant retainUntil, Instant timerExpiresAt) {
        var items = new ArrayList<TransactWriteItem>();
        items.add(saveState(state, expectedVersion));
        if (inbound != null) {
            items.add(putNew(Map.of(KEY, text("INBOX#" + inbound),
                    "expiresAt", number(retainUntil.getEpochSecond()))));
        }
        for (var command : commands) {
            items.add(putNew(Map.of(KEY, text("OUTBOX#" + command.messageId()), "status", text(OUTBOX),
                    "paymentDeadline", text(indexTime(command.timestamp())),
                    "owner", text(command.sagaId().toString()), "type", text(command.type()),
                    "messageId", text(command.messageId().toString()), "body", text(command.body()))));
        }
        if (timerExpiresAt != null) {
            items.add(putNew(Map.of(KEY, text("EXPIRY#" + state.id()),
                    "expiresAt", number(timerExpiresAt.getEpochSecond()))));
        }
        try {
            dynamo.transactWriteItems(request -> request.transactItems(items));
            return true;
        } catch (TransactionCanceledException exception) {
            if (exception.cancellationReasons().stream().anyMatch(reason ->
                    "ConditionalCheckFailed".equals(reason.code()) || "TransactionConflict".equals(reason.code()))) {
                return false;
            }
            throw exception;
        } catch (TransactionConflictException exception) {
            return false;
        }
    }

    @Override
    public List<UUID> duePayments(Instant now, int limit) {
        return due("WAITING_PAYMENT", now, limit).stream().map(UUID::fromString).toList();
    }

    @Override
    public List<String> dueOutbox(Instant now, int limit) {
        return due(OUTBOX, now, limit);
    }

    @Override
    public Optional<Lease> lease(String key, Instant now) {
        var candidate = get(key);
        if (candidate.isEmpty()) {
            return Optional.empty();
        }
        var item = candidate.orElseThrow();
        var lease = UUID.randomUUID().toString();
        try {
            dynamo.updateItem(request -> request.tableName(table).key(key(key))
                    .conditionExpression("paymentDeadline <= :now")
                    .updateExpression("SET paymentDeadline = :until, leaseId = :lease")
                    .expressionAttributeValues(Map.of(":now", text(indexTime(now)),
                            ":until", text(indexTime(now.plus(Duration.ofMinutes(1)))), ":lease", text(lease))));
        } catch (ConditionalCheckFailedException conflict) {
            return Optional.empty();
        }
        return Optional.of(new Lease(key, lease, UUID.fromString(item.get("owner").s()),
                UUID.fromString(item.get("messageId").s()), item.get("type").s(), item.get("body").s()));
    }

    @Override
    public void finish(String key, String lease) {
        try {
            dynamo.deleteItem(request -> request.tableName(table).key(key(key))
                    .conditionExpression("leaseId = :lease")
                    .expressionAttributeValues(Map.of(":lease", text(lease))));
        } catch (ConditionalCheckFailedException ignored) {
            // The lease was already reclaimed. The recipient can deduplicate the stable message ID.
        }
    }

    private TransactWriteItem saveState(State state, long expected) {
        var attributes = new HashMap<String, AttributeValue>();
        attributes.put(KEY, text(state.id().toString()));
        attributes.put("status", text(state.status()));
        attributes.put("version", number(state.version()));
        attributes.put("snapshot", text(state.snapshot()));
        if (state.paymentDeadline() != null) {
            attributes.put("paymentDeadline", text(indexTime(state.paymentDeadline())));
        }
        if (state.expiresAt() != null) {
            attributes.put("expiresAt", number(state.expiresAt().getEpochSecond()));
        }
        if (expected == 0) {
            return putNew(attributes);
        }
        return TransactWriteItem.builder().put(Put.builder().tableName(table).item(attributes)
                .conditionExpression("#revision = :expected").expressionAttributeNames(Map.of("#revision", "version"))
                .expressionAttributeValues(Map.of(":expected", number(expected))).build()).build();
    }

    private TransactWriteItem putNew(Map<String, AttributeValue> item) {
        return TransactWriteItem.builder().put(Put.builder().tableName(table).item(item)
                .conditionExpression("attribute_not_exists(sagaId)").build()).build();
    }

    private List<String> due(String status, Instant now, int limit) {
        var request = QueryRequest.builder().tableName(table).indexName(INDEX).limit(limit)
                .keyConditionExpression("#state = :state AND paymentDeadline <= :now")
                .expressionAttributeNames(Map.of("#state", "status"))
                .expressionAttributeValues(Map.of(":state", text(status), ":now", text(indexTime(now)))).build();
        return dynamo.queryPaginator(request).items().stream().limit(limit).map(item -> item.get(KEY).s()).toList();
    }

    private Optional<Map<String, AttributeValue>> get(String key) {
        var response = dynamo.getItem(request -> request.tableName(table).key(key(key)).consistentRead(true));
        return response.item().isEmpty() ? Optional.empty() : Optional.of(response.item());
    }

    private static Map<String, AttributeValue> key(String key) {
        return Map.of(KEY, text(key));
    }

    private static AttributeValue text(String value) {
        return AttributeValue.fromS(value);
    }

    private static AttributeValue number(long value) {
        return AttributeValue.fromN(Long.toString(value));
    }

    private static String indexTime(Instant instant) {
        return INDEX_TIME.format(instant);
    }

}
